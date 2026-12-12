namespace Ritu

open System
open Temporalio.Common
open Temporalio.Workflows

/// Small helpers for building `TimeSpan`s: `seconds 30.`, `minutes 5.`.
/// Provided here for brevity, but you may prefer a library like Fugit instead.
module Durations =
    let millis (n: float) = TimeSpan.FromMilliseconds n
    let seconds (n: float) = TimeSpan.FromSeconds n
    let minutes (n: float) = TimeSpan.FromMinutes n
    let hours (n: float) = TimeSpan.FromHours n

/// Retry settings, as an F# record with sensible defaults (`{ RetryOpts.Default with MaxAttempts = 3 }`).
/// See also the `Retry` module and the `retryPolicy { }` builder.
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
    member internal r.ToTemporal() =
        RetryPolicy(
            InitialInterval = r.InitialInterval,
            BackoffCoefficient = float32 r.BackoffCoefficient,
            MaximumAttempts = r.MaxAttempts,
            NonRetryableErrorTypes = List.toArray r.NonRetryableErrors,
            MaximumInterval = Option.toNullable r.MaximumInterval
        )

/// Ready-made retry policies for people who prefer plain functions over builders.
module Retry =
    /// Never retry: a single attempt.
    let none = { RetryOpts.Default with MaxAttempts = 1 }
    /// At most `n` attempts in total (the first try counts as one).
    let upTo (n: int) = { RetryOpts.Default with MaxAttempts = n }
    /// Retry forever with Temporal's default backoff.
    let unlimited = RetryOpts.Default

/// Scheduling priority. Unset fields fall back to the server's defaults.
type PriorityOpts =
    { Key: int option
      FairnessKey: string option
      FairnessWeight: float option }
    static member Empty = { Key = None; FairnessKey = None; FairnessWeight = None }
    /// Just a priority key (lower runs first; 1 is the highest).
    static member ofKey (key: int) = { PriorityOpts.Empty with Key = Some key }

/// Options for an activity. Every field is optional so options can be layered:
/// library defaults < options carried by the activity (`withOpts`) < options given at the call.
/// Start from `ActivityOpts.Empty`: `{ ActivityOpts.Empty with StartToClose = Some (seconds 30.) }`.
type ActivityOpts =
    { StartToClose: TimeSpan option
      ScheduleToClose: TimeSpan option
      ScheduleToStart: TimeSpan option
      Heartbeat: TimeSpan option
      Retry: RetryOpts option
      /// Must be unique per workflow run; don't set it for activities called in a loop.
      ActivityId: string option
      /// Shown in the Temporal UI next to the activity.
      Summary: string option
      Priority: PriorityOpts option
      TaskQueue: string option
      CancellationType: ActivityCancellationType option }

    static member Empty =
        { StartToClose = None
          ScheduleToClose = None
          ScheduleToStart = None
          Heartbeat = None
          Retry = None
          ActivityId = None
          Summary = None
          Priority = None
          TaskQueue = None
          CancellationType = None }

    /// `merge under over`: fields set in `over` win; priorities merge field by field.
    static member merge (under: ActivityOpts) (over: ActivityOpts) : ActivityOpts =
        let pick (o: 'a option) (u: 'a option) = if o.IsSome then o else u
        { StartToClose = pick over.StartToClose under.StartToClose
          ScheduleToClose = pick over.ScheduleToClose under.ScheduleToClose
          ScheduleToStart = pick over.ScheduleToStart under.ScheduleToStart
          Heartbeat = pick over.Heartbeat under.Heartbeat
          Retry = pick over.Retry under.Retry
          ActivityId = pick over.ActivityId under.ActivityId
          Summary = pick over.Summary under.Summary
          Priority =
            match under.Priority, over.Priority with
            | Some u, Some o ->
                Some
                    { Key = pick o.Key u.Key
                      FairnessKey = pick o.FairnessKey u.FairnessKey
                      FairnessWeight = pick o.FairnessWeight u.FairnessWeight }
            | u, o -> pick o u
          TaskQueue = pick over.TaskQueue under.TaskQueue
          CancellationType = pick over.CancellationType under.CancellationType }

    /// Applies Temporal's requirement of a timeout (1 minute StartToClose if none is set)
    /// and converts to the SDK's options.
    member internal o.ToTemporal() : ActivityOptions =
        let t = ActivityOptions()
        if o.StartToClose.IsNone && o.ScheduleToClose.IsNone then
            t.StartToCloseTimeout <- Nullable(TimeSpan.FromMinutes 1.)
        o.StartToClose |> Option.iter (fun x -> t.StartToCloseTimeout <- Nullable x)
        o.ScheduleToClose |> Option.iter (fun x -> t.ScheduleToCloseTimeout <- Nullable x)
        o.ScheduleToStart |> Option.iter (fun x -> t.ScheduleToStartTimeout <- Nullable x)
        o.Heartbeat |> Option.iter (fun x -> t.HeartbeatTimeout <- Nullable x)
        o.ActivityId |> Option.iter (fun x -> t.ActivityId <- x)
        o.Summary |> Option.iter (fun x -> t.Summary <- x)
        o.TaskQueue |> Option.iter (fun x -> t.TaskQueue <- x)
        o.CancellationType |> Option.iter (fun x -> t.CancellationType <- x)
        o.Priority
        |> Option.iter (fun p ->
            t.Priority <-
                Priority(Option.toNullable p.Key, Option.toObj p.FairnessKey, Option.toNullable (p.FairnessWeight |> Option.map float32)))
        o.Retry |> Option.iter (fun r -> t.RetryPolicy <- r.ToTemporal())
        t

/// Options for running a child workflow (`Workflow.childWith`). All fields are optional.
/// A `Retry` policy re-runs the child from the start when it fails; the parent only sees a failure
/// once the attempts are exhausted. `Workflow.Info.Attempt` tells a run which attempt it is.
type ChildOpts =
    { /// Fixed workflow id; it stays the same across retries.
      Id: string option
      TaskQueue: string option
      /// Limit for the child including all retries.
      ExecutionTimeout: TimeSpan option
      /// Limit for a single run.
      RunTimeout: TimeSpan option
      Retry: RetryOpts option }
    static member Empty =
        { Id = None; TaskQueue = None; ExecutionTimeout = None; RunTimeout = None; Retry = None }
    member internal o.ToTemporal() : ChildWorkflowOptions =
        let t = ChildWorkflowOptions()
        o.Id |> Option.iter (fun x -> t.Id <- x)
        o.TaskQueue |> Option.iter (fun x -> t.TaskQueue <- x)
        o.ExecutionTimeout |> Option.iter (fun x -> t.ExecutionTimeout <- Nullable x)
        o.RunTimeout |> Option.iter (fun x -> t.RunTimeout <- Nullable x)
        o.Retry |> Option.iter (fun r -> t.RetryPolicy <- r.ToTemporal())
        t

/// `retryPolicy { maxAttempts 3; initialInterval (millis 100.) }`: an alternative to `{ RetryOpts.Default with ... }`.
type RetryPolicyBuilder() =
    member _.Yield(_: unit) = RetryOpts.Default
    member _.Zero() = RetryOpts.Default
    [<CustomOperation("maxAttempts")>]
    member _.MaxAttempts(r: RetryOpts, n: int) = { r with MaxAttempts = n }
    [<CustomOperation("initialInterval")>]
    member _.InitialInterval(r: RetryOpts, d: TimeSpan) = { r with InitialInterval = d }
    [<CustomOperation("maximumInterval")>]
    member _.MaximumInterval(r: RetryOpts, d: TimeSpan) = { r with MaximumInterval = Some d }
    [<CustomOperation("backoff")>]
    member _.Backoff(r: RetryOpts, coefficient: float) = { r with BackoffCoefficient = coefficient }
    [<CustomOperation("nonRetryable")>]
    member _.NonRetryable(r: RetryOpts, errorTypes: string list) = { r with NonRetryableErrors = errorTypes }

/// `activityOptions { startToClose (seconds 30.); retry Retry.none }`: an alternative to `{ ActivityOpts.Empty with ... }`.
type ActivityOptionsBuilder() =
    member _.Yield(_: unit) = ActivityOpts.Empty
    member _.Zero() = ActivityOpts.Empty
    [<CustomOperation("startToClose")>]
    member _.StartToClose(o: ActivityOpts, d: TimeSpan) = { o with StartToClose = Some d }
    [<CustomOperation("scheduleToClose")>]
    member _.ScheduleToClose(o: ActivityOpts, d: TimeSpan) = { o with ScheduleToClose = Some d }
    [<CustomOperation("scheduleToStart")>]
    member _.ScheduleToStart(o: ActivityOpts, d: TimeSpan) = { o with ScheduleToStart = Some d }
    [<CustomOperation("heartbeat")>]
    member _.Heartbeat(o: ActivityOpts, d: TimeSpan) = { o with Heartbeat = Some d }
    [<CustomOperation("retry")>]
    member _.Retry(o: ActivityOpts, r: RetryOpts) = { o with Retry = Some r }
    [<CustomOperation("activityId")>]
    member _.ActivityId(o: ActivityOpts, id: string) = { o with ActivityId = Some id }
    [<CustomOperation("summary")>]
    member _.Summary(o: ActivityOpts, s: string) = { o with Summary = Some s }
    /// Priority key only; use `priorityOpts` for fairness settings.
    [<CustomOperation("priority")>]
    member _.Priority(o: ActivityOpts, key: int) = { o with Priority = Some(PriorityOpts.ofKey key) }
    [<CustomOperation("priorityOpts")>]
    member _.PriorityOpts(o: ActivityOpts, p: PriorityOpts) = { o with Priority = Some p }
    [<CustomOperation("taskQueue")>]
    member _.TaskQueue(o: ActivityOpts, q: string) = { o with TaskQueue = Some q }
    [<CustomOperation("cancellationType")>]
    member _.CancellationType(o: ActivityOpts, c: ActivityCancellationType) = { o with CancellationType = Some c }

/// `childOptions { retry Retry.none }`: an alternative to `{ ChildOpts.Empty with ... }`
type ChildOptionsBuilder() =
    member _.Yield(_: unit) = ChildOpts.Empty
    member _.Zero() = ChildOpts.Empty
    [<CustomOperation("id")>]
    member _.Id(o: ChildOpts, id: string) = { o with Id = Some id }
    [<CustomOperation("runTimeout")>]
    member _.RunTimeout(o: ChildOpts, d: TimeSpan) = { o with RunTimeout = Some d }
    [<CustomOperation("executionTimeout")>]
    member _.ExecutionTimeout(o: ChildOpts, d: TimeSpan) = { o with ExecutionTimeout = Some d }
    [<CustomOperation("taskQueue")>]
    member _.TaskQueue(o: ActivityOpts, q: string) = { o with TaskQueue = Some q }
    [<CustomOperation("retry")>]
    member _.Retry(o: ChildOpts, r: RetryOpts) = { o with Retry = Some r }

[<AutoOpen>]
module OptionBuilders =
    /// Builds a `RetryOpts`.
    let retryPolicy = RetryPolicyBuilder()
    /// Builds an `ActivityOpts`.
    let activityOptions = ActivityOptionsBuilder()
    /// Builds an `ChildOpts`.
    let childOptions = ChildOptionsBuilder()
