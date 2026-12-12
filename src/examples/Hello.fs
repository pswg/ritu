/// The smallest possible activity and workflow.
module Examples.Hello

open Ritu

/// An activity is just a function returning `activity { ... }`.
/// The function's name ("greet") is the Temporal activity type name.
/// A bare final expression is the activity's result (no `return` needed).
let greet (name: string) =
    activity {
        $"Hello, {name}"
    }

/// A workflow calls activities with `Workflow.act`. The call is checked by the compiler:
/// argument and result types come from `greet` itself, no type annotations needed.
let helloFlow name =
    workflow {
        let! greeting = Workflow.act (greet name) |> Call.summary $"greeting {name}"
        return greeting
    }
