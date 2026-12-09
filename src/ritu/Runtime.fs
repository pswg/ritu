namespace Ritu

open System
open System.Collections.Concurrent
open System.Threading
open System.Threading.Tasks
open System.Runtime.InteropServices
open System.Text.Json
open System.Text.Json.Serialization
open Microsoft.FSharp.Quotations
open Temporalio.Activities
open Temporalio.Client
open Temporalio.Common
open Temporalio.Converters
open Temporalio.Exceptions
open Temporalio.Worker
open Temporalio.Workflows

type private TW = Temporalio.Workflows.Workflow
type private TA = Temporalio.Activities.ActivityExecutionContext

/// F#-aware JSON (records, unions, options) for Temporal payloads.
module Json =
    let options =
        JsonFSharpOptions.Default().WithUnionUntagged().WithUnionUnwrapFieldlessTags().ToJsonSerializerOptions()

    let dataConverter =
        DataConverter(DefaultPayloadConverter(options), DefaultFailureConverter())

/// Retry settings, as an F# record with sensible defaults (`RetryOpts.Default with MaxAttempts = 3`).
type RetryOpts =
    { InitialInterval: TimeSpan
      BackoffCoefficient: float
      MaximumInterval: TimeSpan option
      /// 0 = unlimited
      MaxAttempts: int
      NonRetryableErrors: string list }
    static member Default =
        { InitialInterval = TimeSpan.FromSeconds 1.
          BackoffCoefficient = 2.
          MaximumInterval = None
          MaxAttempts = 0
          NonRetryableErrors = [] }

/// Options for calling an activity from a workflow: `{ ActivityOpts.Default with StartToClose = ... }`.
type ActivityOpts =
    { StartToClose: TimeSpan
      ScheduleToClose: TimeSpan option
      Heartbeat: TimeSpan option
      Retry: RetryOpts option }
    static member Default =
        { StartToClose = TimeSpan.FromMinutes 1.
          ScheduleToClose = None
          Heartbeat = None
          Retry = None }
    member internal o.ToTemporal() =
        let t = ActivityOptions(StartToCloseTimeout = Nullable o.StartToClose)
        o.ScheduleToClose |> Option.iter (fun x -> t.ScheduleToCloseTimeout <- Nullable x)
        o.Heartbeat |> Option.iter (fun x -> t.HeartbeatTimeout <- Nullable x)
        o.Retry
        |> Option.iter (fun r ->
            t.RetryPolicy <-
                RetryPolicy(
                    InitialInterval = r.InitialInterval,
                    BackoffCoefficient = float32 r.BackoffCoefficient,
                    MaximumAttempts = r.MaxAttempts,
                    NonRetryableErrorTypes = List.toArray r.NonRetryableErrors,
                    MaximumInterval = Option.toNullable r.MaximumInterval
                ))
        t

/// Helpers usable inside `activity { }`.
[<AbstractClass; Sealed>]
type Activity =
    /// Temporal's context for the running activity (attempt number, info, ...).
    static member Context = TA.Current
    static member CancellationToken = TA.Current.CancellationToken
    /// Records liveness (and optional progress details) so a long activity isn't timed out.
    static member Heartbeat([<ParamArray>] details: obj[]) = TA.Current.Heartbeat details

/// Process-wide table of F# workflows, looked up by the dynamic host below.
module internal WorkflowRegistry =
    type Entry = { InputType: Type; Run: obj -> Task<obj> }
    let table = ConcurrentDictionary<string, Entry>()

/// The single Temporal workflow class that dispatches to every F# `workflow { }` by name.
/// Temporal requires attribute-annotated classes; this keeps that detail out of user code.
[<Workflow(Dynamic = true)>]
type FsWorkflowHost() =
    [<WorkflowRun>]
    member _.RunAsync(args: IRawValue[]) : Task<obj> =
        let name = TW.Info.WorkflowType
        match WorkflowRegistry.table.TryGetValue name with
        | true, e ->
            let input =
                if args.Length = 0 then null
                else TW.PayloadConverter.ToValue(args[0].Payload, e.InputType)
            e.Run input
        | _ -> raise (ApplicationFailureException($"No F# workflow named '%s{name}' is registered", nonRetryable = true))

module private Impl =
    let act (opts: ActivityOpts) (call: Expr) : Workflow<'o> =
        let name, args = Quotes.nameAndArgs call
        Wf(fun () -> TW.ExecuteActivityAsync<'o>(name, args |> List.toArray, opts.ToTemporal()))

/// Operations available inside `workflow { }`. All are replay-safe.
[<AbstractClass; Sealed>]
type Workflow =
    /// Calls an activity: `let! msg = Workflow.act (greet "Ada")`.
    static member act([<ReflectedDefinition>] call: Expr<Activity<'o>>) : Workflow<'o> =
        Impl.act ActivityOpts.Default call

    /// Calls an activity with explicit timeouts / retry policy.
    static member actWith(opts: ActivityOpts, [<ReflectedDefinition>] call: Expr<Activity<'o>>) : Workflow<'o> =
        Impl.act opts call

    /// Runs another F# workflow as a child: `let! r = Workflow.child (otherFlow input)`.
    static member child([<ReflectedDefinition>] call: Expr<Workflow<'o>>) : Workflow<'o> =
        let name, args = Quotes.nameAndArgs call
        Wf(fun () -> TW.ExecuteChildWorkflowAsync<'o>(name, args |> List.toArray, ChildWorkflowOptions()))

    /// Durable timer (survives worker restarts).
    static member sleep(d: TimeSpan) : Workflow<unit> = Wf(fun () -> task { do! TW.DelayAsync d })

    /// Suspends until `condition` becomes true (re-evaluated as the workflow makes progress).
    static member waitUntil(condition: unit -> bool) : Workflow<unit> =
        Wf(fun () -> task { do! TW.WaitConditionAsync(Func<bool> condition) })

    /// Deterministic replacement for `DateTime.UtcNow`.
    static member UtcNow = TW.UtcNow
    /// Deterministic replacement for `Guid.NewGuid()`.
    static member NewGuid() = TW.NewGuid()
    static member Info = TW.Info

/// Describes how to start a workflow.
type StartOpts = { Id: string; TaskQueue: string }

module Client =
    /// Connects using F#-friendly JSON serialization.
    let connect (target: string) : Task<TemporalClient> =
        TemporalClient.ConnectAsync(TemporalClientConnectOptions(target, DataConverter = Json.dataConverter))

[<AbstractClass; Sealed>]
type Temporal =
    /// Starts a workflow and returns its handle: `Temporal.start client opts (greetFlow "Ada")`.
    static member start(client: TemporalClient, opts: StartOpts, [<ReflectedDefinition>] call: Expr<Workflow<'o>>) =
        let name, args = Quotes.nameAndArgs call
        client.StartWorkflowAsync(name, args |> List.toArray, WorkflowOptions(opts.Id, opts.TaskQueue))

    /// Starts a workflow and awaits its result.
    static member execute(client: TemporalClient, opts: StartOpts, [<ReflectedDefinition>] call: Expr<Workflow<'o>>) : Task<'o> =
        task {
            let name, args = Quotes.nameAndArgs call
            let! h = client.StartWorkflowAsync(name, args |> List.toArray, WorkflowOptions(opts.Id, opts.TaskQueue))
            return! h.GetResultAsync<'o>()
        }

/// Worker setup, fluent:
/// `Worker.options "queue"  .Activity(greet)  .Workflow(greetFlow)`, then `Worker.run (client, opts, ct)`.
[<AutoOpen>]
module WorkerExtensions =
    type TemporalWorkerOptions with
        /// Registers an F# activity function; its name is the function's name.
        member opts.Activity([<ReflectedDefinition>] quote: Expr<'i -> Activity<'o>>) =
            let mi = Quotes.methodOf quote
            let name = mi.Name
            let fn = Delegate.CreateDelegate(typeof<Func<'i, Activity<'o>>>, mi) :?> Func<'i, Activity<'o>>
            let invoke = Func<obj[], obj>(fun a -> let (Act run) = fn.Invoke(unbox<'i> a[0]) in box (run ()))
            opts.AddActivity(ActivityDefinition.Create(name, typeof<Task<'o>>, [| typeof<'i> |], 0, invoke))

        /// Registers an F# workflow function; its name is the function's name.
        member opts.Workflow([<ReflectedDefinition>] quote: Expr<'i -> Workflow<'o>>) =
            let mi = Quotes.methodOf quote
            let name = mi.Name
            let fn = Delegate.CreateDelegate(typeof<Func<'i, Workflow<'o>>>, mi) :?> Func<'i, Workflow<'o>>
            WorkflowRegistry.table[name] <-
                { InputType = typeof<'i>
                  Run = fun o -> task { let (Wf run) = fn.Invoke(unbox<'i> o) in let! r = run () in return box r } }
            if not (opts.Workflows |> Seq.exists (fun w -> w.Dynamic)) then
                opts.AddWorkflow<FsWorkflowHost>() |> ignore
            opts

[<AbstractClass; Sealed>]
type Worker =
    static member options(taskQueue: string) = TemporalWorkerOptions(taskQueue)

    /// Runs the worker until cancelled.
    static member run(client: TemporalClient, opts: TemporalWorkerOptions, ct: CancellationToken) : Task =
        task {
            use w = new TemporalWorker(client, opts)
            do! w.ExecuteAsync ct
        }
