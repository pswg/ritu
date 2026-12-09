# Demo

Interactive console app that runs the [examples](../examples/README.md) against a Temporal server. It starts a worker in-process and offers a menu of workflows to execute.

1. Start a local dev server (needs the [Temporal CLI](https://docs.temporal.io/cli)):

   ```bash
   temporal server start-dev
   ```

2. In another terminal, run the demo (optionally pass a different `host:port`):

   ```bash
   dotnet run --project src/demo
   ```

3. Pick a number; `q` quits. Each demo prompts for its parameters (Enter accepts the `[default]`; **Esc returns to the menu**). Try the retries demo with 1, 4, then 5 failures to see the retry limit. Watch executions at http://localhost:8233.
