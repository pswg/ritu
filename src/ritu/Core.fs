namespace Ritu

open System
open System.Threading.Tasks

/// Shared, allocation-light plumbing for the activity and workflow builders.
module internal Thunk =
    let ret (x: 'a) : unit -> Task<'a> = fun () -> Task.FromResult x

    let bind (m: unit -> Task<'a>) (f: 'a -> (unit -> Task<'b>)) : unit -> Task<'b> =
        fun () ->
            task {
                let! a = m ()
                return! f a ()
            }

    let combine (a: unit -> Task<unit>) (b: unit -> Task<'a>) : unit -> Task<'a> =
        fun () ->
            task {
                do! a ()
                return! b ()
            }

    let tryWith (body: unit -> Task<'a>) (handler: exn -> (unit -> Task<'a>)) : unit -> Task<'a> =
        fun () ->
            task {
                try
                    return! body ()
                with e ->
                    return! handler e ()
            }

    let tryFinally (body: unit -> Task<'a>) (compensation: unit -> unit) : unit -> Task<'a> =
        fun () ->
            task {
                try
                    return! body ()
                finally
                    compensation ()
            }

    let whileLoop (guard: unit -> bool) (body: unit -> Task<unit>) : unit -> Task<unit> =
        fun () ->
            task {
                while guard () do
                    do! body ()
            }

    let using (res: #IDisposable) (f: _ -> (unit -> Task<'a>)) : unit -> Task<'a> =
        fun () ->
            task {
                try
                    return! f res ()
                finally
                    (res :> IDisposable).Dispose()
            }

    let ofAsync (a: Async<'a>) : unit -> Task<'a> = fun () -> Async.StartAsTask a

    let ofTask (t: Task) : unit -> Task<unit> = fun () -> task { do! t }

/// A unit of work that runs inside a Temporal activity (non-deterministic code is fine here).
/// It may carry default options (see `withOpts`) that apply whenever a workflow calls it.
[<Struct>]
type Activity<'T> = internal Act of run: (unit -> Task<'T>) * opts: ActivityOpts

/// A deterministic orchestration that runs inside a Temporal workflow.
[<Struct>]
type Workflow<'T> = internal Wf of (unit -> Task<'T>)

/// A pending call to an activity, with its (still adjustable) options. Returned by `Workflow.act`;
/// refine it with `Call.withOpts` and friends, then `let!` it inside `workflow { }`.
type ActivityCall<'o> = internal { Name: string; Args: obj list; Opts: ActivityOpts }

/// Attaches default options to an activity value or to an activity function. Later `withOpts`
/// (and options given at the call site) override earlier ones field by field.
///   `activity { ... } |> withOpts opts`      `let greet' = withOpts opts greet`
type WithOpts =
    static member Apply(o: ActivityOpts, a: Activity<'T>) : Activity<'T> =
        let (Act(run, under)) = a in Act(run, ActivityOpts.merge under o)
    static member Apply(o: ActivityOpts, f: 'a -> Activity<'T>) : 'a -> Activity<'T> =
        fun x -> WithOpts.Apply(o, f x)

[<AutoOpen>]
module ActivityOptionsOps =
    let inline withOpts (o: ActivityOpts) (x: ^a) : ^a =
        ((^a or WithOpts): (static member Apply: ActivityOpts * ^a -> ^a) (o, x))

/// Adjusts the options of a pending activity call: `Workflow.act (charge card) |> Call.withOpts opts`.
module Call =
    let internal exec (c: ActivityCall<'o>) : Task<'o> =
        Temporalio.Workflows.Workflow.ExecuteActivityAsync<'o>(c.Name, List.toArray c.Args, c.Opts.ToTemporal())

    /// Layers `opts` over the call's current options.
    let withOpts (opts: ActivityOpts) (c: ActivityCall<'o>) = { c with Opts = ActivityOpts.merge c.Opts opts }
    let startToClose (d: TimeSpan) c = withOpts { ActivityOpts.Empty with StartToClose = Some d } c
    let scheduleToClose (d: TimeSpan) c = withOpts { ActivityOpts.Empty with ScheduleToClose = Some d } c
    let heartbeat (d: TimeSpan) c = withOpts { ActivityOpts.Empty with Heartbeat = Some d } c
    let retry (r: RetryOpts) c = withOpts { ActivityOpts.Empty with Retry = Some r } c
    let activityId (id: string) c = withOpts { ActivityOpts.Empty with ActivityId = Some id } c
    let summary (s: string) c = withOpts { ActivityOpts.Empty with Summary = Some s } c
    let priority (key: int) c = withOpts { ActivityOpts.Empty with Priority = Some(PriorityOpts.ofKey key) } c
    /// Turns the call into a `Workflow<'o>` (`let!` on the call itself does this implicitly).
    let run (c: ActivityCall<'o>) : Workflow<'o> = Wf(fun () -> exec c)

[<AutoOpen>]
module Builders =
    let internal runA (Act(f, _)) = f ()
    let internal runW (Wf f) = f ()
    let internal mk (f: unit -> Task<'a>) = Act(f, ActivityOpts.Empty)

    type ActivityBuilder() =
        member _.Return(x: 'a) = mk (Thunk.ret x)
        member _.Yield(x: 'a) = mk (Thunk.ret x)
        member _.ReturnFrom(a: Activity<'a>) = a
        member _.ReturnFrom(t: Task<'a>) = mk (fun () -> t)
        member _.ReturnFrom(a: Async<'a>) = mk (Thunk.ofAsync a)
        member _.Zero() = mk (Thunk.ret ())
        member _.Delay(f: unit -> Activity<'a>) = mk (fun () -> runA (f ()))
        member _.Run(a: Activity<'a>) = a
        member _.Combine(a: Activity<unit>, b: Activity<'a>) =
            let (Act(a, _)), (Act(b, _)) = a, b in mk (Thunk.combine a b)
        member _.Bind(a: Activity<'a>, f: 'a -> Activity<'b>) =
            let (Act(a, _)) = a in mk (Thunk.bind a (fun x -> let (Act(g, _)) = f x in g))
        member _.Bind(t: Task<'a>, f: 'a -> Activity<'b>) =
            mk (Thunk.bind (fun () -> t) (fun x -> let (Act(g, _)) = f x in g))
        member _.Bind(t: Task, f: unit -> Activity<'b>) =
            mk (Thunk.bind (Thunk.ofTask t) (fun () -> let (Act(g, _)) = f () in g))
        member _.Bind(a: Async<'a>, f: 'a -> Activity<'b>) =
            mk (Thunk.bind (Thunk.ofAsync a) (fun x -> let (Act(g, _)) = f x in g))
        member _.TryWith(a: Activity<'a>, h: exn -> Activity<'a>) =
            let (Act(a, _)) = a in mk (Thunk.tryWith a (fun e -> let (Act(g, _)) = h e in g))
        member _.TryFinally(a: Activity<'a>, c: unit -> unit) =
            let (Act(a, _)) = a in mk (Thunk.tryFinally a c)
        member _.While(guard: unit -> bool, body: Activity<unit>) =
            let (Act(b, _)) = body in mk (Thunk.whileLoop guard b)
        member _.Using(r: #IDisposable, f: _ -> Activity<'a>) =
            mk (Thunk.using r (fun x -> let (Act(g, _)) = f x in g))
        member this.For(xs: seq<'a>, f: 'a -> Activity<unit>) =
            this.Using(xs.GetEnumerator(), fun e ->
                this.While((fun () -> e.MoveNext()), this.Delay(fun () -> f e.Current)))

    /// Workflow code must be deterministic, so (unlike activities) `Async` is deliberately not bindable:
    /// it would hop onto the thread pool and break replay. Await Temporal's own tasks instead.
    type WorkflowBuilder() =
        member _.Return(x: 'a) = Wf(Thunk.ret x)
        member _.Yield(x: 'a) = Wf(Thunk.ret x)
        member _.ReturnFrom(w: Workflow<'a>) = w
        member _.ReturnFrom(t: Task<'a>) = Wf(fun () -> t)
        member _.ReturnFrom(c: ActivityCall<'a>) = Wf(fun () -> Call.exec c)
        member _.Zero() = Wf(Thunk.ret ())
        member _.Delay(f: unit -> Workflow<'a>) = Wf(fun () -> runW (f ()))
        member _.Run(w: Workflow<'a>) = w
        member _.Combine(a: Workflow<unit>, b: Workflow<'a>) =
            let (Wf a), (Wf b) = a, b in Wf(Thunk.combine a b)
        member _.Bind(w: Workflow<'a>, f: 'a -> Workflow<'b>) =
            let (Wf a) = w in Wf(Thunk.bind a (fun x -> let (Wf g) = f x in g))
        member _.Bind(t: Task<'a>, f: 'a -> Workflow<'b>) =
            Wf(Thunk.bind (fun () -> t) (fun x -> let (Wf g) = f x in g))
        member _.Bind(c: ActivityCall<'a>, f: 'a -> Workflow<'b>) =
            Wf(Thunk.bind (fun () -> Call.exec c) (fun x -> let (Wf g) = f x in g))
        member _.Bind(t: Task, f: unit -> Workflow<'b>) =
            Wf(Thunk.bind (Thunk.ofTask t) (fun () -> let (Wf g) = f () in g))
        member _.TryWith(w: Workflow<'a>, h: exn -> Workflow<'a>) =
            let (Wf a) = w in Wf(Thunk.tryWith a (fun e -> let (Wf g) = h e in g))
        member _.TryFinally(w: Workflow<'a>, c: unit -> unit) =
            let (Wf a) = w in Wf(Thunk.tryFinally a c)
        member _.While(guard: unit -> bool, body: Workflow<unit>) =
            let (Wf b) = body in Wf(Thunk.whileLoop guard b)
        member _.Using(r: #IDisposable, f: _ -> Workflow<'a>) =
            Wf(Thunk.using r (fun x -> let (Wf g) = f x in g))
        member this.For(xs: seq<'a>, f: 'a -> Workflow<unit>) =
            this.Using(xs.GetEnumerator(), fun e ->
                this.While((fun () -> e.MoveNext()), this.Delay(fun () -> f e.Current)))

    /// Defines a Temporal activity body.
    let activity = ActivityBuilder()
    /// Defines a Temporal workflow body.
    let workflow = WorkflowBuilder()
