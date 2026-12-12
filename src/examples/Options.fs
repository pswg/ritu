/// Activity options: timeouts, retry policy, priority, activity id and summary.
/// Options can be given where the activity is defined, derived from another activity,
/// or supplied by the workflow at the call. Precedence, lowest to highest:
///   library defaults  <  options carried by the activity (`withOpts`)  <  options at the call.
/// Fields are merged one by one, so an override only replaces what it sets.
module Examples.Options

open System
open Ritu
open Ritu.Durations

// ---------------------------------------------------------------------------
// 1. Defaults at the activity definition
// ---------------------------------------------------------------------------

/// Options are plain values, so they can be shared. `activityOptions { }` is a builder;
/// the record-update spelling below it is equivalent.
let chargeOpts =
    activityOptions {
        startToClose (seconds 30.)
        retry (retryPolicy { maxAttempts 3; initialInterval (millis 100.) })
        summary "Charge the customer's card"
    }

let chargeOptsAsRecord =
    { ActivityOpts.Empty with
        StartToClose = Some(seconds 30.)
        Retry = Some { RetryOpts.Default with MaxAttempts = 3; InitialInterval = millis 100. }
        Summary = Some "Charge the customer's card" }

/// Fails until `succeedOnAttempt` (attempts are numbered from 1) so retries are visible.
let private failUntil (succeedOnAttempt: int) (what: string) =
    activity {
        let attempt = Activity.Context.Info.Attempt
        if attempt < succeedOnAttempt then
            failwith $"{what}: transient failure on attempt {attempt}"
        return $"{what}: succeeded on attempt {attempt}"
    }

/// `|> withOpts` attaches the options to the activity. Any workflow calling `charge`
/// gets 3 attempts and a 30 second timeout without saying so.
let charge (succeedOnAttempt: int) =
    failUntil succeedOnAttempt "charge" |> withOpts chargeOpts

/// Options can also be written inline.
let notify (succeedOnAttempt: int) =
    failUntil succeedOnAttempt "notify"
    |> withOpts (activityOptions { startToClose (seconds 5.); retry Retry.none })

// ---------------------------------------------------------------------------
// 2. A variant of an existing activity
// ---------------------------------------------------------------------------

/// `withOpts` also takes a whole activity function. The result is a new activity, registered
/// under its own name (`worker.Activity(chargeOnce)`), that runs the same code with other defaults.
let chargeOnce = withOpts (activityOptions { retry Retry.none }) charge

// ---------------------------------------------------------------------------
// 3. Options at the call, from the workflow
// ---------------------------------------------------------------------------

/// No options at the call: `charge`'s own options apply (3 attempts).
let defaultsFlow (succeedOnAttempt: int) =
    workflow {
        try
            return! Workflow.act (charge succeedOnAttempt)
        with _ ->
            return "gave up after the activity's own 3 attempts"
    }

/// `Workflow.actWith(opts, call)`: override only the retry policy. The 30 second timeout and the
/// summary still come from `chargeOpts`.
let moreRetriesFlow (succeedOnAttempt: int) =
    workflow {
        try
            return! Workflow.actWith (activityOptions { retry (Retry.upTo 6) }, charge succeedOnAttempt)
        with _ ->
            return "gave up after 6 attempts"
    }

/// `act call |> Call.withOpts opts`: the same thing as a pipeline. Small `Call.*` helpers set
/// single fields, and `let!` binds the call directly.
let pipelineFlow (succeedOnAttempt: int) =
    workflow {
        try
            let! result =
                Workflow.act (charge succeedOnAttempt)
                |> Call.retry (Retry.upTo 2)
                |> Call.summary "Charge (first attempt only gets one retry)"
                |> Call.priority 1
            return result
        with _ ->
            return "gave up after 2 attempts"
    }

/// The variant from section 2: never retried, even though `charge` allows 3 attempts.
let variantFlow (succeedOnAttempt: int) =
    workflow {
        try
            return! Workflow.act (chargeOnce succeedOnAttempt)
        with _ ->
            return "chargeOnce failed and was not retried"
    }

/// Everything at once: an explicit activity id (must be unique per workflow run, so it is not
/// meant for loops), fairness priority, timeouts and an unlimited retry with a cap on the delay.
let kitchenSinkFlow (succeedOnAttempt: int) =
    workflow {
        let opts =
            activityOptions {
                activityId "kitchen-sink-notification"
                summary "Send the notification"
                scheduleToClose (minutes 5.)
                startToClose (seconds 10.)
                heartbeat (seconds 5.)
                priorityOpts { PriorityOpts.ofKey 2 with FairnessKey = Some "tenant-a"; FairnessWeight = Some 1.5 }
                retry (retryPolicy { maxAttempts 5; initialInterval (millis 50.); maximumInterval (seconds 1.); backoff 1.5 })
            }
        return! Workflow.actWith (opts, notify succeedOnAttempt)
    }
