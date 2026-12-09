/// What you can do inside `workflow { }`. Workflow code must be deterministic: it is
/// replayed from history. Use the `Workflow.*` helpers instead of clocks, GUIDs, or
/// `Async` (which is intentionally not bindable here).
module Examples.WorkflowFeatures

open System
open Ritu
open Examples.ActivityFeatures

/// Inputs and outputs are plain F# records; they are serialized with F#-aware JSON.
type Order = { Customer: string; Items: string list }

type Receipt = { Customer: string; Lines: string list; Total: int }

/// Sequencing, loops, durable timers (`Workflow.sleep`) and records.
let orderFlow (order: Order) =
    workflow {
        let mutable lines = []
        for item in order.Items do
            let! n = Workflow.act (fetchLength item)
            lines <- $"{item}:{n}" :: lines
        do! Workflow.sleep (TimeSpan.FromMilliseconds 200.) // survives worker restarts
        let total = order.Items |> List.sumBy String.length
        return { Customer = order.Customer; Lines = List.rev lines; Total = total }
    }

/// Per-call timeouts and retry policy via `Workflow.actWith`.
let resilientFlow (succeedOnAttempt: int) =
    workflow {
        let opts =
            { ActivityOpts.Default with
                StartToClose = TimeSpan.FromSeconds 10.
                Retry = Some { RetryOpts.Default with
                                 InitialInterval = TimeSpan.FromMilliseconds 100.
                                 MaxAttempts = 5 } }
        return! Workflow.actWith (opts, flaky succeedOnAttempt)
    }

/// Failures are ordinary exceptions: catch them with try/with.
let fallbackFlow (succeedOnAttempt: int) =
    workflow {
        try
            let opts = { ActivityOpts.Default with Retry = Some { RetryOpts.Default with MaxAttempts = 1 } }
            return! Workflow.actWith (opts, flaky succeedOnAttempt)
        with _ ->
            return "fell back after failure"
    }

/// Child workflows: `Workflow.child` runs another F# workflow as part of this one.
let parentFlow (names: string list) =
    workflow {
        let mutable greetings = []
        for n in names do
            let! g = Workflow.child (Hello.helloFlow n)
            greetings <- g :: greetings
        return List.rev greetings
    }
