open System
open System.Threading
open System.Threading.Tasks
open Ritu
open Examples
open Examples.WorkflowFeatures

let queue = "demo"

/// A prompt shown before a demo runs. `Default` is used when the user just presses Enter.
type Param = { Name: string; Default: string }

type Demo =
    { Title: string
      Params: Param list
      /// Receives the raw answers, in the order of `Params`.
      Run: Temporalio.Client.TemporalClient -> StartOpts -> string list -> Task<string> }

let private int' (s: string) =
    match Int32.TryParse s with
    | true, n -> n
    | _ -> failwith $"'{s}' is not a number"

let private show x = $"%A{x}"

let demos =
    [ { Title = "Hello: activity called from a workflow"
        Params = [ { Name = "Name"; Default = "Ada" } ]
        Run = fun c o a -> task { let! r = Temporal.execute (c, o, Hello.helloFlow a[0]) in return show r } }
      { Title = "Order: loop, activities, durable sleep, records"
        Params =
          [ { Name = "Customer"; Default = "Ada" }
            { Name = "Items (comma separated)"; Default = "apple,kiwi" } ]
        Run = fun c o a ->
            task {
                let items = a[1].Split(',', StringSplitOptions.TrimEntries ||| StringSplitOptions.RemoveEmptyEntries) |> List.ofArray
                let! r = Temporal.execute (c, o, orderFlow { Customer = a[0]; Items = items })
                return show r
            } }
      { Title = "Retries: flaky activity fails N times, then succeeds (retry limit is 5 attempts)"
        Params = [ { Name = "Failures before success"; Default = "2" } ]
        Run = fun c o a -> Temporal.execute (c, o, resilientFlow (int' a[0] + 1)) }
      { Title = "Fallback: outer workflow catches a retried child workflow (3 runs allowed), returns how often it ran"
        Params = [ { Name = "Times the inner workflow fails (3+ = gives up)"; Default = "2" } ]
        Run = fun c o a -> task { let! r = Temporal.execute (c, o, fallbackFlow (int' a[0])) in return show r } }
      { Title = "Child workflows"
        Params = [ { Name = "Names (comma separated)"; Default = "Ada,Grace" } ]
        Run = fun c o a ->
            task {
                let names = a[0].Split(',', StringSplitOptions.TrimEntries ||| StringSplitOptions.RemoveEmptyEntries) |> List.ofArray
                let! r = Temporal.execute (c, o, ``long workflow name with spaces`` names)
                return show r
            } } ]

/// Reads a line; returns None if the user presses Escape. Falls back to plain
/// ReadLine when input is redirected (e.g. piped).
let readLineOrEsc () : string option =
    if Console.IsInputRedirected then
        Option.ofObj (Console.ReadLine())
    else
        let sb = Text.StringBuilder()
        let rec loop () =
            let k = Console.ReadKey(true)
            match k.Key with
            | ConsoleKey.Escape -> printfn ""; None
            | ConsoleKey.Enter -> printfn ""; Some(sb.ToString())
            | ConsoleKey.Backspace ->
                if sb.Length > 0 then
                    sb.Length <- sb.Length - 1
                    Console.Write "\b \b"
                loop ()
            | _ when not (Char.IsControl k.KeyChar) ->
                sb.Append k.KeyChar |> ignore
                Console.Write k.KeyChar
                loop ()
            | _ -> loop ()
        loop ()

/// Prompts for each parameter. None = cancelled with Escape.
let prompt (ps: Param list) : string list option =
    let rec go acc = function
        | [] -> Some(List.rev acc)
        | p :: rest ->
            printf "  %s [%s]: " p.Name p.Default
            match readLineOrEsc () with
            | None -> None
            | Some "" -> go (p.Default :: acc) rest
            | Some v -> go (v :: acc) rest
    go [] ps

let rec menu client =
    task {
        printfn "\nFs.Temporal demo (q to quit; Esc at a prompt returns here)"
        demos |> List.iteri (fun i d -> printfn "  %d) %s" (i + 1) d.Title)
        printf "> "
        match Console.ReadLine() with
        | null | "q" -> ()
        | s ->
            match Int32.TryParse s with
            | true, n when n >= 1 && n <= demos.Length ->
                let d = demos[n - 1]
                match prompt d.Params with
                | None -> printfn "  (cancelled)"
                | Some answers ->
                    try
                        let! r = d.Run client { Id = $"demo-{Guid.NewGuid()}"; TaskQueue = queue } answers
                        printfn "Result: %s" r
                    with e -> printfn "Failed: %s" (e.GetBaseException().Message)
            | _ -> printfn "Pick a number from the list."
            return! menu client
    }

[<EntryPoint>]
let main argv =
    task {
        let target = if argv.Length > 0 then argv[0] else "localhost:7233"
        let! client = Client.connect target
        use cts = new CancellationTokenSource()
        let worker =
            Worker.options(queue)
                .Activity(Hello.greet)
                .Activity(ActivityFeatures.fetchLength)
                .Activity(ActivityFeatures.sumValid)
                .Activity(ActivityFeatures.countSlowly)
                .Activity(ActivityFeatures.flaky)
                .Workflow(Hello.helloFlow)
                .Workflow(orderFlow)
                .Workflow(resilientFlow)
                .Workflow(unreliableFlow)
                .Workflow(fallbackFlow)
                .Workflow(``long workflow name with spaces``)
        let running = Worker.run (client, worker, cts.Token)
        do! menu client
        cts.Cancel()
        try do! running with :? OperationCanceledException -> ()
        return 0
    }
    |> fun t -> t.GetAwaiter().GetResult()
