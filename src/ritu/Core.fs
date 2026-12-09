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
[<Struct>]
type Activity<'T> = internal Act of (unit -> Task<'T>)

/// A deterministic orchestration that runs inside a Temporal workflow.
[<Struct>]
type Workflow<'T> = internal Wf of (unit -> Task<'T>)

[<AutoOpen>]
module Builders =
    let internal runA (Act f) = f ()
    let internal runW (Wf f) = f ()

    type ActivityBuilder() =
        member _.Return(x: 'a) = Act(Thunk.ret x)
        member _.Yield(x: 'a) = Act(Thunk.ret x)
        member _.ReturnFrom(a: Activity<'a>) = a
        member _.ReturnFrom(t: Task<'a>) = Act(fun () -> t)
        member _.ReturnFrom(a: Async<'a>) = Act(Thunk.ofAsync a)
        member _.Zero() = Act(Thunk.ret ())
        member _.Delay(f: unit -> Activity<'a>) = Act(fun () -> runA (f ()))
        member _.Run(a: Activity<'a>) = a
        member _.Combine(a: Activity<unit>, b: Activity<'a>) =
            let (Act a), (Act b) = a, b in Act(Thunk.combine a b)
        member _.Bind(a: Activity<'a>, f: 'a -> Activity<'b>) =
            let (Act a) = a in Act(Thunk.bind a (fun x -> let (Act g) = f x in g))
        member _.Bind(t: Task<'a>, f: 'a -> Activity<'b>) =
            Act(Thunk.bind (fun () -> t) (fun x -> let (Act g) = f x in g))
        member _.Bind(t: Task, f: unit -> Activity<'b>) =
            Act(Thunk.bind (Thunk.ofTask t) (fun () -> let (Act g) = f () in g))
        member _.Bind(a: Async<'a>, f: 'a -> Activity<'b>) =
            Act(Thunk.bind (Thunk.ofAsync a) (fun x -> let (Act g) = f x in g))
        member _.TryWith(a: Activity<'a>, h: exn -> Activity<'a>) =
            let (Act a) = a in Act(Thunk.tryWith a (fun e -> let (Act g) = h e in g))
        member _.TryFinally(a: Activity<'a>, c: unit -> unit) =
            let (Act a) = a in Act(Thunk.tryFinally a c)
        member _.While(guard: unit -> bool, body: Activity<unit>) =
            let (Act b) = body in Act(Thunk.whileLoop guard b)
        member _.Using(r: #IDisposable, f: _ -> Activity<'a>) =
            Act(Thunk.using r (fun x -> let (Act g) = f x in g))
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
        member _.Zero() = Wf(Thunk.ret ())
        member _.Delay(f: unit -> Workflow<'a>) = Wf(fun () -> runW (f ()))
        member _.Run(w: Workflow<'a>) = w
        member _.Combine(a: Workflow<unit>, b: Workflow<'a>) =
            let (Wf a), (Wf b) = a, b in Wf(Thunk.combine a b)
        member _.Bind(w: Workflow<'a>, f: 'a -> Workflow<'b>) =
            let (Wf a) = w in Wf(Thunk.bind a (fun x -> let (Wf g) = f x in g))
        member _.Bind(t: Task<'a>, f: 'a -> Workflow<'b>) =
            Wf(Thunk.bind (fun () -> t) (fun x -> let (Wf g) = f x in g))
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
