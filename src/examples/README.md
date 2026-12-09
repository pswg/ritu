# Examples

Definitions only (no `main`); read the inline docs in each file. Run them with the [`demo`](../demo/README.md) project.

| File | Shows |
|------|-------|
| `Hello.fs` | Smallest activity and workflow; typed `Workflow.act` call |
| `ActivityFeatures.fs` | Binding Task/Async, loops, try/with, heartbeats, cancellation, attempt number |
| `WorkflowFeatures.fs` | Records as input/output, durable sleep, retry/timeout options, error handling, child workflows |

Notes: the function name is the Temporal type name, so it must be unique per process; each takes a single input (use a record for several values).
