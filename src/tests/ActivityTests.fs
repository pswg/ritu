module Ritu.Tests.ActivityTests

open System
open System.Threading.Tasks
open Xunit
open Ritu
open Ritu.Durations

// Activities used as test subjects. They must be module-level so quotations can name them.

let mutable bodyRuns = 0

let plain (name: string) = activity { return $"hi {name}" }

let counted (n: int) =
    activity {
        bodyRuns <- bodyRuns + 1
        return n * 2
    }

let baseOpts = activityOptions { startToClose (seconds 30.); summary "base" }

let withDefaults (n: int) = activity { return n } |> withOpts baseOpts

let variant = withOpts (activityOptions { retry Retry.none; summary "variant" }) withDefaults

let optsOf (a: Activity<'a>) = let (Act(_, o)) = a in o
let run (a: Activity<'a>) : 'a = (runA a).GetAwaiter().GetResult()

// ---- activity { } and withOpts ----------------------------------------------------------------

[<Fact>]
let ``a plain activity carries empty options`` () = Assert.Equal(ActivityOpts.Empty, optsOf (plain "x"))

[<Fact>]
let ``activity bodies run only when executed`` () =
    bodyRuns <- 0
    let a = counted 21
    Assert.Equal(0, bodyRuns)
    Assert.Equal(42, run a)
    Assert.Equal(1, bodyRuns)

[<Fact>]
let ``withOpts on an activity value attaches the options`` () =
    Assert.Equal(baseOpts, optsOf (withDefaults 1))
    Assert.Equal(5, run (withDefaults 5))

[<Fact>]
let ``withOpts works inline and in a pipeline`` () =
    let a = activity { return 1 } |> withOpts (activityOptions { activityId "x" })
    Assert.Equal(Some "x", (optsOf a).ActivityId)

[<Fact>]
let ``a later withOpts overrides an earlier one field by field`` () =
    let a =
        activity { return 1 }
        |> withOpts (activityOptions { startToClose (seconds 5.); summary "first" })
        |> withOpts (activityOptions { summary "second"; heartbeat (seconds 1.) })
    let o = optsOf a
    Assert.Equal(Some(seconds 5.), o.StartToClose)
    Assert.Equal(Some "second", o.Summary)
    Assert.Equal(Some(seconds 1.), o.Heartbeat)

[<Fact>]
let ``withOpts on a function layers over the options the function already sets`` () =
    let o = optsOf (variant 1)
    Assert.Equal(Some(seconds 30.), o.StartToClose) // from baseOpts
    Assert.Equal(Some "variant", o.Summary) // overridden
    Assert.Equal(Some Retry.none, o.Retry) // added
    Assert.Equal(7, run (variant 7))

[<Fact>]
let ``withOpts on a function does not change the original`` () =
    Assert.Equal(baseOpts, optsOf (withDefaults 1))

[<Fact>]
let ``activities can still be composed with let!, loops and try`` () =
    let a =
        activity {
            let! x = Task.FromResult 2
            let! y = async { return 3 }
            let mutable total = x + y
            for i in 1..3 do total <- total + i
            try
                failwith "boom"
            with _ -> total <- total + 100
            return total
        }
    Assert.Equal(111, run a)

// ---- quotation handling -------------------------------------------------------------------------

[<Fact>]
let ``Workflow.act names the activity and evaluates its arguments`` () =
    let c = Workflow.act (plain ("a" + "b"))
    Assert.Equal("plain", c.Name)
    Assert.Equal<obj list>([ box "ab" ], c.Args)

[<Fact>]
let ``Workflow.act picks up the options attached to the activity`` () =
    let c = Workflow.act (withDefaults 3)
    Assert.Equal("withDefaults", c.Name)
    Assert.Equal(baseOpts, c.Opts)

[<Fact>]
let ``Workflow.act on an activity without options has empty options`` () =
    Assert.Equal(ActivityOpts.Empty, (Workflow.act (plain "x")).Opts)

[<Fact>]
let ``a function-valued binding is called under the binding's name`` () =
    let c = Workflow.act (variant 9)
    Assert.Equal("variant", c.Name)
    Assert.Equal<obj list>([ box 9 ], c.Args)
    Assert.Equal(Some "variant", c.Opts.Summary)
    Assert.Equal(Some Retry.none, c.Opts.Retry)

[<Fact>]
let ``evaluating the call for options does not run the activity body`` () =
    bodyRuns <- 0
    Workflow.act (counted 1) |> ignore
    Assert.Equal(0, bodyRuns)

[<Fact>]
let ``Quotes rejects anything that is not a call to a named function`` () =
    Assert.ThrowsAny<ArgumentException>(fun () -> Quotes.nameAndArgs <@ if bodyRuns > 0 then 1 else 2 @> |> ignore) |> ignore

// ---- Call.* -----------------------------------------------------------------------------------------

[<Fact>]
let ``Call.withOpts overrides the activity's own options`` () =
    let c = Workflow.act (withDefaults 1) |> Call.withOpts (activityOptions { summary "call"; heartbeat (seconds 2.) })
    Assert.Equal(Some "call", c.Opts.Summary)
    Assert.Equal(Some(seconds 2.), c.Opts.Heartbeat)
    Assert.Equal(Some(seconds 30.), c.Opts.StartToClose)

[<Fact>]
let ``Call helpers each set one field`` () =
    let c =
        Workflow.act (plain "x")
        |> Call.startToClose (seconds 1.)
        |> Call.scheduleToClose (seconds 2.)
        |> Call.heartbeat (seconds 3.)
        |> Call.retry Retry.none
        |> Call.activityId "id"
        |> Call.summary "s"
        |> Call.priority 4
    Assert.Equal(Some(seconds 1.), c.Opts.StartToClose)
    Assert.Equal(Some(seconds 2.), c.Opts.ScheduleToClose)
    Assert.Equal(Some(seconds 3.), c.Opts.Heartbeat)
    Assert.Equal(Some Retry.none, c.Opts.Retry)
    Assert.Equal(Some "id", c.Opts.ActivityId)
    Assert.Equal(Some "s", c.Opts.Summary)
    Assert.Equal(Some(PriorityOpts.ofKey 4), c.Opts.Priority)

[<Fact>]
let ``later Call helpers win over earlier ones`` () =
    let c = Workflow.act (plain "x") |> Call.summary "one" |> Call.summary "two"
    Assert.Equal(Some "two", c.Opts.Summary)

// ---- worker registration ----------------------------------------------------------------------------

let private activityNames (o: Temporalio.Worker.TemporalWorkerOptions) =
    o.Activities |> Seq.map (fun a -> a.Name) |> Seq.toList

[<Fact>]
let ``Worker.Activity registers module functions by name`` () =
    let o = Worker.options("q").Activity(plain)
    Assert.Equal<string list>([ "plain" ], activityNames o)

[<Fact>]
let ``Worker.Activity registers function-valued bindings under their own name`` () =
    let o = Worker.options("q").Activity(withDefaults).Activity(variant)
    Assert.Equal<string list>([ "withDefaults"; "variant" ], activityNames o)

[<Fact>]
let ``a registered activity has the activity's input and result types`` () =
    let def = Worker.options("q").Activity(variant).Activities |> Seq.exactlyOne
    Assert.Equal(typeof<Task<int>>, def.ReturnType)
    Assert.Equal<Type seq>([ typeof<int> ], def.ParameterTypes)
