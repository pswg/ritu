# Ritu

Idiomatic F# wrapper and utilities for working with [Temporal.io](https://docs.temporal.io/).

Ritu lets you write Temporal activities and workflows as plain F# functions. You do not need classes or attributes.

## Getting started

You need:

- The [.NET SDK](https://dotnet.microsoft.com/download) (the projects target `net10.0`)
- The [Temporal CLI](https://docs.temporal.io/cli), to run a local server

Start a local Temporal server:

```bash
temporal server start-dev
```

Run the demo in a second terminal. It starts a worker and shows a menu of example workflows:

```bash
dotnet run --project src/demo
```

Open http://localhost:8233 to see the executions in the Temporal UI. The code for each demo is in [src/examples](src/examples).

### Your first workflow

An activity is a function that returns an `activity { }`. A workflow is a function that returns a `workflow { }`. The function names become the Temporal type names.

```fs
open Ritu

let greet (name: string) =
    activity {
        $"Hello, {name}"
    }

let helloFlow name =
    workflow {
        let! greeting = Workflow.act (greet name)
        return greeting
    }
```

Register both on a worker, and start the workflow from a client:

```fs
let! client = Client.connect "localhost:7233"

let worker =
    Worker.options("my-queue")
        .Activity(greet)
        .Workflow(helloFlow)

// Run the worker until the token is cancelled
let running = Worker.run (client, worker, cts.Token)

// Start the workflow and wait for the result
let! result =
    Temporal.execute (client, { Id = "hello-1"; TaskQueue = "my-queue" }, helloFlow "Ada")
```

## How it works

Ritu uses F# [computation expressions](https://learn.microsoft.com/dotnet/fsharp/language-reference/computation-expressions) and [quotations](https://learn.microsoft.com/dotnet/fsharp/language-reference/code-quotations). If you are new to Temporal, read about [workflows](https://docs.temporal.io/workflows) and [activities](https://docs.temporal.io/activities) first.

### `activity { }` and `workflow { }`

Both are computation expression builders. Inside them you can use `let!`, `do!`, `try/with`, `try/finally`, `use`, `while` and `for`.

| Builder | Runs as | Can `let!` |
|---|---|---|
| `activity { }` | A Temporal activity. Normal code is allowed, including I/O and non-deterministic code. | `Activity`, `Task`, `Async` |
| `workflow { }` | A Temporal workflow. The code must be [deterministic](https://docs.temporal.io/workflows#deterministic-constraints). | `Workflow`, `Task`, `Workflow.act` calls |

`Async` is not allowed in a `workflow { }`. It moves work to the thread pool, which breaks replay.

Both builders are lazy. Nothing runs until Temporal runs it.

### Type-checked activity calls

`Workflow.act (greet name)` looks like a normal function call. Ritu reads the quoted call to get the function name and the argument values. The compiler checks the argument and result types, so you do not write type annotations or use strings for names.

- `Workflow.child (otherFlow input)` runs an F# workflow as a child workflow.
- `Temporal.start` and `Temporal.execute` start a workflow from a client in the same way.

### Workflow helpers

These are safe to use in a workflow because they are replay-safe:

| Helper | Use |
|---|---|
| `Workflow.sleep` | A durable timer. It survives worker restarts. |
| `Workflow.waitUntil` | Wait until a condition is true. |
| `Workflow.UtcNow` | Replaces `DateTime.UtcNow`. |
| `Workflow.NewGuid()` | Replaces `Guid.NewGuid()`. |
| `Workflow.Info` | Information about the running workflow. |

Inside an activity, use `Activity.Heartbeat`, `Activity.CancellationToken` and `Activity.Context`.

Failures are normal exceptions. Use `try/with` in a workflow to handle them.

### Options

Activity options are F# records. Each field is optional, so you can layer them. When two layers set the same field, the later one wins:

1. Library defaults (a `StartToClose` of 1 minute if you set no timeout)
2. Options attached to the activity with `withOpts`
3. Options given at the call site

```fs
// Defaults that go with the activity
let charge (card: Card) =
    activity { ... }
    |> withOpts { ActivityOpts.Empty with Retry = Some Retry.none }

// Refine at the call site
let! receipt =
    Workflow.act (charge card)
    |> Call.startToClose (seconds 30.)
    |> Call.summary "charge card"

// Or give all options at once
let! receipt = Workflow.actWith (opts, charge card)
```

You can build options in three ways:

- Record syntax: `{ ActivityOpts.Empty with StartToClose = Some (seconds 10.) }`
- The `activityOptions { }` builder: `activityOptions { startToClose (seconds 10.); retry Retry.none }`
- Functions on the `Call` module, such as `Call.retry` and `Call.heartbeat`

Retry policies have the same choice of styles: `{ RetryOpts.Default with MaxAttempts = 3 }`, the `retryPolicy { }` builder, or the ready-made `Retry.none`, `Retry.upTo n` and `Retry.unlimited`. The `Durations` module has the short helpers `millis`, `seconds`, `minutes` and `hours`.

### Workers and clients

- `Client.connect` makes a client that serializes F# records, unions and options to JSON.
- `Worker.options "queue"` starts a worker configuration. Add `.Activity(f)` and `.Workflow(f)` for each function. The function name is the registered name.
- `Worker.run` runs the worker until you cancel it.

Temporal needs a class with attributes for each workflow. Ritu includes one [dynamic workflow](https://docs.temporal.io/dynamic-handler) host that sends each call to the correct F# function by name, so your code stays free of these details.

### Examples

| File | Shows |
|---|---|
| [Hello.fs](src/examples/Hello.fs) | The smallest activity and workflow |
| [WorkflowFeatures.fs](src/examples/WorkflowFeatures.fs) | Loops, durable timers, retries, `try/with`, child workflows |
| [Options.fs](src/examples/Options.fs) | Activity and retry options |

### TODO:
- [X] Ability to specify default activity options when defining activities, e.g.

      ```fs
      let greet (name: string) =
          activity {
              ...
          }
          |> withOpts { ActivityOpts.Default with Retry = Retry.none }
      ```

- [X] Support F# display names for activities and workflows, e.g.

      ```fs
      let ``activity with long name`` () =
          activity {
              ...
          }

      let ``workflow with long name`` () =
          workflow {
              ...
          }
      ```

- [ ] Call conventional workflows and activities definitions from a Ritu CE, e.g.

      ```fs
      open Temporalio.Activities

      type MyActivities() =
          [<Activity>]
          member _.Greet(name: string) : string =
              $"Hello, {name}!"

      let myWorkflow =
          activity {
              let! result = Workflow.act (MyActivities.Greet "Ada")
              return result
          }
      ```

- [ ] More idiomatic syntax for creating workers and clients. 

