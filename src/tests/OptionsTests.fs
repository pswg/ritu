module Ritu.Tests.OptionsTests

open System
open Xunit
open Temporalio.Workflows
open Ritu
open Ritu.Durations

// ---- Durations and Retry helpers ------------------------------------------------------------

[<Fact>]
let ``duration helpers build TimeSpans`` () =
    Assert.Equal(TimeSpan.FromMilliseconds 250., millis 250.)
    Assert.Equal(TimeSpan.FromSeconds 30., seconds 30.)
    Assert.Equal(TimeSpan.FromMinutes 5., minutes 5.)
    Assert.Equal(TimeSpan.FromHours 2., hours 2.)

[<Fact>]
let ``Retry.none allows a single attempt`` () = Assert.Equal(1, Retry.none.MaxAttempts)

[<Fact>]
let ``Retry.upTo sets the attempt limit and keeps other defaults`` () =
    let r = Retry.upTo 4
    Assert.Equal(4, r.MaxAttempts)
    Assert.Equal(RetryOpts.Default.InitialInterval, r.InitialInterval)
    Assert.Equal(RetryOpts.Default.BackoffCoefficient, r.BackoffCoefficient)

[<Fact>]
let ``Retry.unlimited means zero maximum attempts`` () = Assert.Equal(0, Retry.unlimited.MaxAttempts)

[<Fact>]
let ``RetryOpts converts to a Temporal retry policy`` () =
    let r =
        { RetryOpts.Default with
            InitialInterval = millis 100.
            BackoffCoefficient = 1.5
            MaximumInterval = Some(seconds 2.)
            MaxAttempts = 5
            NonRetryableErrors = [ "Bad"; "Worse" ] }
    let p = r.ToTemporal()
    Assert.Equal(millis 100., p.InitialInterval)
    Assert.Equal(1.5f, p.BackoffCoefficient)
    Assert.Equal(Nullable(seconds 2.), p.MaximumInterval)
    Assert.Equal(5, p.MaximumAttempts)
    Assert.Equal<string seq>([ "Bad"; "Worse" ], p.NonRetryableErrorTypes)

[<Fact>]
let ``RetryOpts without a maximum interval leaves it unset`` () =
    Assert.False((RetryOpts.Default.ToTemporal()).MaximumInterval.HasValue)

// ---- ActivityOpts.merge -----------------------------------------------------------------------

[<Fact>]
let ``merge with Empty on either side is the identity`` () =
    let o = { ActivityOpts.Empty with StartToClose = Some(seconds 5.); Summary = Some "s" }
    Assert.Equal(o, ActivityOpts.merge o ActivityOpts.Empty)
    Assert.Equal(o, ActivityOpts.merge ActivityOpts.Empty o)

[<Fact>]
let ``merge prefers the over side and keeps the rest`` () =
    let under =
        { ActivityOpts.Empty with
            StartToClose = Some(seconds 5.)
            Summary = Some "under"
            ActivityId = Some "id-under" }
    let over = { ActivityOpts.Empty with StartToClose = Some(seconds 9.); Heartbeat = Some(seconds 1.) }
    let m = ActivityOpts.merge under over
    Assert.Equal(Some(seconds 9.), m.StartToClose)
    Assert.Equal(Some(seconds 1.), m.Heartbeat)
    Assert.Equal(Some "under", m.Summary)
    Assert.Equal(Some "id-under", m.ActivityId)

[<Fact>]
let ``merge replaces a retry policy as a whole`` () =
    let under = { ActivityOpts.Empty with Retry = Some { RetryOpts.Default with InitialInterval = millis 5. } }
    let over = { ActivityOpts.Empty with Retry = Some Retry.none }
    Assert.Equal(Some Retry.none, (ActivityOpts.merge under over).Retry)

[<Fact>]
let ``merge combines priorities field by field`` () =
    let under =
        { ActivityOpts.Empty with
            Priority = Some { Key = Some 3; FairnessKey = Some "tenant"; FairnessWeight = None } }
    let over = { ActivityOpts.Empty with Priority = Some { PriorityOpts.Empty with Key = Some 1; FairnessWeight = Some 2. } }
    let p = (ActivityOpts.merge under over).Priority.Value
    Assert.Equal(Some 1, p.Key)
    Assert.Equal(Some "tenant", p.FairnessKey)
    Assert.Equal(Some 2., p.FairnessWeight)

[<Fact>]
let ``merge takes a priority from whichever side has one`` () =
    let withP = { ActivityOpts.Empty with Priority = Some(PriorityOpts.ofKey 2) }
    Assert.Equal(Some(PriorityOpts.ofKey 2), (ActivityOpts.merge withP ActivityOpts.Empty).Priority)
    Assert.Equal(Some(PriorityOpts.ofKey 2), (ActivityOpts.merge ActivityOpts.Empty withP).Priority)

// ---- ActivityOpts -> Temporal ----------------------------------------------------------------------

[<Fact>]
let ``an empty ActivityOpts gets a one minute StartToClose timeout`` () =
    let t = ActivityOpts.Empty.ToTemporal()
    Assert.Equal(Nullable(minutes 1.), t.StartToCloseTimeout)
    Assert.False(t.ScheduleToCloseTimeout.HasValue)

[<Fact>]
let ``ScheduleToClose alone does not get a default StartToClose`` () =
    let t = { ActivityOpts.Empty with ScheduleToClose = Some(minutes 10.) }.ToTemporal()
    Assert.False(t.StartToCloseTimeout.HasValue)
    Assert.Equal(Nullable(minutes 10.), t.ScheduleToCloseTimeout)

[<Fact>]
let ``an explicit StartToClose is kept`` () =
    let t = { ActivityOpts.Empty with StartToClose = Some(seconds 7.) }.ToTemporal()
    Assert.Equal(Nullable(seconds 7.), t.StartToCloseTimeout)

[<Fact>]
let ``every ActivityOpts field reaches the Temporal options`` () =
    let o =
        { StartToClose = Some(seconds 10.)
          ScheduleToClose = Some(minutes 5.)
          ScheduleToStart = Some(seconds 3.)
          Heartbeat = Some(seconds 2.)
          Retry = Some(Retry.upTo 4)
          ActivityId = Some "my-id"
          Summary = Some "my summary"
          Priority = Some { Key = Some 2; FairnessKey = Some "tenant-a"; FairnessWeight = Some 1.5 }
          TaskQueue = Some "other-queue"
          CancellationType = Some ActivityCancellationType.Abandon }
    let t = o.ToTemporal()
    Assert.Equal(Nullable(seconds 10.), t.StartToCloseTimeout)
    Assert.Equal(Nullable(minutes 5.), t.ScheduleToCloseTimeout)
    Assert.Equal(Nullable(seconds 3.), t.ScheduleToStartTimeout)
    Assert.Equal(Nullable(seconds 2.), t.HeartbeatTimeout)
    Assert.Equal(4, t.RetryPolicy.MaximumAttempts)
    Assert.Equal("my-id", t.ActivityId)
    Assert.Equal("my summary", t.Summary)
    Assert.Equal(Nullable 2, t.Priority.PriorityKey)
    Assert.Equal("tenant-a", t.Priority.FairnessKey)
    Assert.Equal(Nullable 1.5f, t.Priority.FairnessWeight)
    Assert.Equal("other-queue", t.TaskQueue)
    Assert.Equal(ActivityCancellationType.Abandon, t.CancellationType)

// ---- builders ----------------------------------------------------------------------------------

[<Fact>]
let ``retryPolicy builder sets each field`` () =
    let r =
        retryPolicy {
            maxAttempts 7
            initialInterval (millis 20.)
            maximumInterval (seconds 3.)
            backoff 3.
            nonRetryable [ "Fatal" ]
        }
    Assert.Equal(7, r.MaxAttempts)
    Assert.Equal(millis 20., r.InitialInterval)
    Assert.Equal(Some(seconds 3.), r.MaximumInterval)
    Assert.Equal(3., r.BackoffCoefficient)
    Assert.Equal<string list>([ "Fatal" ], r.NonRetryableErrors)

[<Fact>]
let ``retryPolicy builder equals the record spelling`` () =
    Assert.Equal({ RetryOpts.Default with MaxAttempts = 1 }, retryPolicy { maxAttempts 1 })

[<Fact>]
let ``activityOptions builder sets each field`` () =
    let o =
        activityOptions {
            startToClose (seconds 1.)
            scheduleToClose (seconds 2.)
            scheduleToStart (seconds 3.)
            heartbeat (seconds 4.)
            retry Retry.none
            activityId "abc"
            summary "sum"
            priority 2
            taskQueue "q"
            cancellationType ActivityCancellationType.TryCancel
        }
    Assert.Equal(Some(seconds 1.), o.StartToClose)
    Assert.Equal(Some(seconds 2.), o.ScheduleToClose)
    Assert.Equal(Some(seconds 3.), o.ScheduleToStart)
    Assert.Equal(Some(seconds 4.), o.Heartbeat)
    Assert.Equal(Some Retry.none, o.Retry)
    Assert.Equal(Some "abc", o.ActivityId)
    Assert.Equal(Some "sum", o.Summary)
    Assert.Equal(Some(PriorityOpts.ofKey 2), o.Priority)
    Assert.Equal(Some "q", o.TaskQueue)
    Assert.Equal(Some ActivityCancellationType.TryCancel, o.CancellationType)

[<Fact>]
let ``activityOptions with a single operation leaves the rest unset`` () =
    Assert.Equal({ ActivityOpts.Empty with Retry = Some Retry.none }, activityOptions { retry Retry.none })

[<Fact>]
let ``activityOptions priorityOpts carries fairness settings`` () =
    let p = { PriorityOpts.ofKey 1 with FairnessKey = Some "k"; FairnessWeight = Some 0.5 }
    Assert.Equal(Some p, (activityOptions { priorityOpts p }).Priority)

[<Fact>]
let ``an empty activityOptions block equals Empty`` () = Assert.Equal(ActivityOpts.Empty, activityOptions { () })

// ---- ChildOpts --------------------------------------------------------------------------------------

[<Fact>]
let ``ChildOpts.Empty leaves Temporal's defaults alone`` () =
    let t = ChildOpts.Empty.ToTemporal()
    Assert.False(t.ExecutionTimeout.HasValue)
    Assert.False(t.RunTimeout.HasValue)
    Assert.Null(t.RetryPolicy)

[<Fact>]
let ``every ChildOpts field reaches the Temporal options`` () =
    let o =
        { Id = Some "child-1"
          TaskQueue = Some "q2"
          ExecutionTimeout = Some(minutes 1.)
          RunTimeout = Some(seconds 30.)
          Retry = Some(Retry.upTo 3) }
    let t = o.ToTemporal()
    Assert.Equal("child-1", t.Id)
    Assert.Equal("q2", t.TaskQueue)
    Assert.Equal(Nullable(minutes 1.), t.ExecutionTimeout)
    Assert.Equal(Nullable(seconds 30.), t.RunTimeout)
    Assert.Equal(3, t.RetryPolicy.MaximumAttempts)
