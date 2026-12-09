/// What you can do inside `activity { }`. Activities are ordinary, non-deterministic
/// code: do I/O, use the clock, call APIs. Temporal retries them on failure.
module Examples.ActivityFeatures

open System
open System.Threading.Tasks
open Ritu

/// `let!` binds Task, Task<'a>, Async<'a> and other activities interchangeably.
let fetchLength (text: string) =
    activity {
        do! Task.Delay 10                          // plain Task
        let! upper = async { return text.ToUpper() } // F# Async
        let! n = Task.FromResult upper.Length      // Task<'a>
        return n
    }

/// Loops, `use`, and try/with all work. Here an item that fails is skipped.
let sumValid (inputs: string list) =
    activity {
        let mutable total = 0
        for s in inputs do
            try
                total <- total + int s
            with :? FormatException -> ()
        return total
    }

/// Long-running work should heartbeat and honour cancellation. `Activity.Context`
/// exposes Temporal's own context (attempt number, info, ...).
let countSlowly (n: int) =
    activity {
        let mutable i = 0
        while i < n && not Activity.CancellationToken.IsCancellationRequested do
            do! Task.Delay 50
            Activity.Heartbeat(i)
            i <- i + 1
        return i
    }

/// Fails on early attempts so a retry policy can be demonstrated; see
/// `WorkflowFeatures.resilientFlow`. Attempts are numbered from 1.
let flaky (succeedOnAttempt: int) =
    activity {
        let attempt = Activity.Context.Info.Attempt
        if attempt < succeedOnAttempt then
            failwith $"transient failure on attempt {attempt}"
        return $"succeeded on attempt {attempt}"
    }
