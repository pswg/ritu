/// What you can do inside `workflow { }`. Workflow code must be deterministic: it is
/// replayed from history. Use the `Workflow.*` helpers instead of clocks, GUIDs, or
/// `Async` (which is intentionally not bindable here).
module Examples.WorkflowFeatures

open System
open Microsoft.FSharp.Data.UnitSystems.SI.UnitNames
open Ritu.Call
open Temporalio.Exceptions
open Ritu
open Ritu.Durations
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
            activityOptions {
                startToClose (seconds 10.)
                retry (retryPolicy { initialInterval (millis 100.); maxAttempts 5 })
            }
        return! Workflow.actWith (opts, flaky succeedOnAttempt)
    }

/// How many times the outer workflow lets the inner one run before giving up.
let private maxRuns = 3

/// The inner workflow fails its first `failures` runs, then succeeds. Each retry is a fresh run, and
/// `Workflow.Info.Attempt` (numbered from 1) says which one this is. A workflow fails by raising an
/// `ApplicationFailureException`; any other exception is treated as a bug and retried forever instead.
let unreliableFlow (failures: int) =
    workflow {
        let run = Workflow.Info.Attempt
        if run <= failures then
            raise (ApplicationFailureException($"inner workflow failed on run {run}", errorType = "Transient"))
        return run
    }

/// Error handling plus workflow options. `Workflow.childWith` runs the inner workflow with a fixed id,
/// a timeout and a retry policy (`maxRuns` attempts). The outer workflow catches the failure that
/// reaches it once those attempts are used up, and returns how many times the inner workflow ran.
let fallbackFlow (failures: int) =
    workflow {
        let opts =
            childOptions {
                id $"{Workflow.Info.WorkflowId}-inner"
                executionTimeout (minutes 1.)
                retry (retryPolicy { maxAttempts maxRuns; initialInterval (millis 100.) })
            }
        try
            return! Workflow.childWith (opts, unreliableFlow failures)   // runs until it succeeds: its own run count
        with :? ChildWorkflowFailureException ->
            return maxRuns                                              // every allowed run failed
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

/// Long activity name with spaces
let ``long activity name`` (name: string) =
    activity {
        return $"Hello, {name}"
    }
    
/// Long workflow name with spaces
let ``long workflow name`` (name: string) =
    workflow {
        let! result = Workflow.act (``long activity name`` name)
        return result
    }
