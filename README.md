# dagrunner — a DAG workflow execution engine from scratch

A workflow engine in the spirit of Airflow/Luigi, built from scratch in
pure Python 3 (standard library only): define tasks and their
dependencies, and the engine schedules them topologically, runs
independent tasks in parallel, retries failures with exponential
backoff, enforces timeouts, skips dependents of failed tasks, and
persists run state so an interrupted workflow can resume without
re-running finished work.

## Features

- **Dependency graph validation** — unknown dependencies, self-loops,
  duplicates, and cycles are rejected before anything runs (Kahn's
  algorithm, with the cycle members named in the error).
- **Parallel scheduling** — a task launches the moment all its
  dependencies have succeeded; concurrency is bounded by
  `max_workers` on a thread pool.
- **Retries with exponential backoff** — per-task `retries`,
  `retry_delay` (doubled each attempt), and a `retry_max_delay` cap.
- **Timeouts** — per attempt. Shell tasks are killed via
  `subprocess` timeout; callable tasks are abandoned and marked
  `timed_out` (Python threads can't be force-killed — see Limitations).
- **Failure propagation** — dependents of a failed/timed-out task are
  `skipped` (transitively) and never execute; unrelated branches keep
  running to completion.
- **Persistent run state + resume** — state is written atomically
  (temp file + rename) to JSON after every transition. `--resume`
  skips tasks that already succeeded and re-runs the rest under the
  same run id.
- **Structured run report** — per-task status, attempts, timing,
  captured output/error, plus counts and an overall verdict; available
  as a dict/JSON and a human-readable summary.
- **Two task kinds** — Python callables (library API, decorator
  supported) and shell commands (JSON spec), so the same engine drives
  in-process pipelines and external tools.

## Usage

### Library

```python
from dagrunner import DAG, Runner, Task

dag = DAG("etl")

@dag.task("extract")
def extract():
    return "1000 rows"

@dag.task("clean", depends_on=["extract"], retries=2, retry_delay=0.5)
def clean():
    ...

dag.add(Task("load", command=["python3", "load.py"],
             depends_on=["clean"], timeout=60))

report = Runner(max_workers=4, state_path="run-state.json").run(dag)
print(report.summary())
```

### CLI with a JSON spec

```json
{
  "name": "etl-demo",
  "tasks": [
    {"name": "extract", "command": ["python3", "-c", "print('extracted 1000 rows')"]},
    {"name": "clean",   "command": ["python3", "-c", "print('cleaned')"],
     "depends_on": ["extract"], "retries": 2, "retry_delay": 0.2},
    {"name": "enrich",  "command": ["python3", "-c", "print('enriched')"],
     "depends_on": ["extract"]},
    {"name": "load",    "command": ["python3", "-c", "print('loaded')"],
     "depends_on": ["clean", "enrich"], "timeout": 10}
  ]
}
```

```console
$ python -m dagrunner validate examples/etl.json
workflow 'etl-demo': 4 tasks, valid DAG
order: extract -> clean -> enrich -> load

$ python -m dagrunner run examples/etl.json --state state.json
workflow 'etl-demo' run be71237fe0b1
  clean                    succeeded  0.026s
  enrich                   succeeded  0.027s
  extract                  succeeded  0.026s
  load                     succeeded  0.026s
  -> SUCCESS (succeeded=4)

$ python -m dagrunner run examples/etl.json --state state.json --resume
# tasks already succeeded in state.json are not re-run
```

Exit codes: `0` success, `1` workflow failed, `2` invalid spec —
safe to use in scripts and CI.

## How scheduling works

```
   validate (Kahn) ──> pending set
                            |
              ┌─────────────┴──────────────┐
              v                            v
   deps all succeeded?            any dep failed/skipped?
        launch on pool                 mark SKIPPED
              |                            |
              v                            v
   retry w/ backoff, timeout      propagate to dependents
              |
              v
   record result, persist state JSON (atomic rename), repeat
```

The scheduler loop is deliberately simple: repeatedly scan the pending
set, launch everything newly-ready, mark everything newly-doomed, and
wait for completions. With task counts in the hundreds this is plenty;
the design keeps all state transitions in one thread, so the report
and state file need no fine-grained locking.

## Design decisions & tradeoffs

- **Skip, don't fail, dependents.** A dependent that never ran is
  `skipped`, distinct from `failed` — the report shows exactly which
  task is the root cause and which tasks were collateral.
- **State after every transition**, written atomically, so killing the
  process mid-run loses at most the in-flight task. Resume trusts only
  `succeeded` entries; everything else re-runs.
- **Deterministic ordering** (alphabetical tie-breaks) makes runs and
  tests reproducible.
- **Threads, not processes**, for callables: ideal for I/O-bound
  pipeline steps and shell-outs. CPU-bound Python tasks would want a
  process pool — the `Runner` interface leaves room for that.
- **Backoff sleep is injectable**, which keeps retry tests fast and
  lets embedders plug in their own timing.

## Limitations

- Callable timeouts abandon the attempt on a daemon thread rather than
  killing it (a Python constraint); shell-command timeouts do kill the
  process. Prefer shell tasks for untrusted/long-running work.
- Single-machine execution; no distributed workers or scheduling/cron
  layer — this is the execution core those would sit on top of.

## Tests

24 tests covering cycle/self/unknown-dependency detection, topological
ordering, runtime dependency ordering, measured parallelism (4 x 0.3s
tasks finish well under serial time), the `max_workers` concurrency
bound, retry success/exhaustion, exact backoff delay sequence
(including the cap), skip propagation to dependents but not siblings,
callable and shell timeouts, shell output/stderr capture, JSON spec
loading, state persistence, resume semantics (succeeded tasks provably
not re-run), and the CLI:

```console
$ python -m unittest discover -s tests -v
Ran 24 tests in 1.163s
OK
```

## License

MIT — see [LICENSE](LICENSE).
