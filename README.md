# Ritu

Idiomatic F# wrapper and utilities for working with Temporal.io 

## TODO:
- [ ] Ability to specify default activity options when defining activities, e.g.

      ```fs
      let greet (name: string) =
          activity {
              ...
          }
          |> withOpts { ActivityOpts.Default with Retry = Retry.none }
      ```

- [ ] Support F# display names for activities and workflows, e.g.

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

