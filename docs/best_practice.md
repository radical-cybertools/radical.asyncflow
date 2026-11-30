
# Best Practices for AsyncFlow

AsyncFlow is built on top of Python’s `asyncio`, combining asynchronous execution and task dependency management with a simple API.
This page outlines **recommended practices** when using AsyncFlow effectively in your projects.

---

## Why Best Practices Matter

Async programming can easily lead to:

- Hard-to-debug concurrency bugs 🚨
- Deadlocks or race conditions 💥
- Inefficient task scheduling ⚠️

By following these best practices, you can:

- Make your workflows reliable 🏅
- Maximize concurrency 🔥
- Keep code maintainable 🔧

---

## Structure Your Tasks Clearly

- Define **small, composable tasks** that each do one thing well.
- Prefer pure functions or side-effect-free coroutines as tasks.
- Use `@flow.function_task` or `@flow.executable_task` decorators consistently.

!!! tip
    Name your tasks clearly to improve logs and debugging
    ```python
    @flow.function_task
    async def fetch_data(url): ...
    ```
---

## Inspect Task and Block State

Every future returned by a task or block call exposes a `.state` attribute that tracks its lifecycle:

| State | Meaning |
|---|---|
| `"PENDING"` | Registered; waiting for dependencies to resolve |
| `"RUNNING"` | Submitted to the backend and executing |
| `"DONE"` | Completed successfully |
| `"FAILED"` | Raised an exception |
| `"CANCELLED"` | Cancelled before or during execution |

```python
fut = my_task()
print(fut.state)  # "PENDING" — not yet submitted

await asyncio.sleep(0)
print(fut.state)  # "RUNNING" or "DONE" depending on backend speed

await fut
print(fut.state)  # "DONE", "FAILED", or "CANCELLED"
```

!!! tip
    Prefer reading `.state` over combining `fut.done()` + `fut.exception()` — `.state` is explicit
    about which terminal outcome occurred without a separate branch.

---

## React to Task Completion Without Background Coroutines

A common mistake is spawning one background coroutine per task to monitor its completion:

```python
# ❌ Anti-pattern: one coroutine per task
async def watch(fut):
    await fut
    handle(fut.result())


for fut in futs:
    asyncio.create_task(watch(fut))  # N coroutines for N tasks
```

Use `add_done_callback` instead — one callback function handles all completions, zero extra coroutines:

```python
# ✅ Correct: zero coroutines, purely event-driven
def on_done(fut):
    if fut.cancelled():
        print(f"cancelled — state={fut.state}")
    elif fut.exception():
        print(f"failed: {fut.exception()} — state={fut.state}")
    else:
        print(f"done: {fut.result()} — state={fut.state}")


for fut in [task1(), task2(), task3()]:
    fut.add_done_callback(on_done)
```

!!! note
    The callback fires synchronously from within the event loop when the future settles.
    Keep it fast — offload heavy work to a queue or schedule it with `asyncio.create_task`.
    `fut.state` is already set before the callback fires, so it is safe to read inside.

---

## Use Dependencies Correctly

Tasks can depend on the output of other tasks:

- Make your dependency graph explicit by passing task futures as arguments, **positional or keyword**.
- Don’t block unnecessarily: let AsyncFlow schedule dependencies.

!!! tip
    Tasks that don’t depend on each other run in parallel automatically.

```python
flow = await WorkflowEngine.create(dry_run=True)


@flow.function_task
async def task_a():
    await asyncio.sleep(2)  # (1)!
    return "a"


@flow.function_task
async def task_b():
    await asyncio.sleep(2)  # (2)!
    return "b"


@flow.function_task
async def task_c(a_result, b_result=None):
    await asyncio.sleep(2)
    return a_result + b_result


result = task_c(task_a(), b_result=task_b())  # (3)!
```

1. Task A will run asynchronously (independently)
2. Task B will run asynchronously (independently)
3. Task C will wait implicitly for both tasks, whether they are passed positionally or as keyword arguments

!!! warning
    Futures nested inside containers (`task_c([task_a(), task_b()])`) are **not** tracked as dependencies. Pass each future as its own argument. See [Task Dependencies](dependencies.md) for the full rules.

---

## Await Only at the Top Level

- Inside your workflow logic, don’t await intermediate tasks.
- Let AsyncFlow build the graph; only await the final or root tasks you care about.
- Awaiting early forces serialization and kills concurrency.

!!! warning
    Avoid this as it will be slower:

```python
await task_a()
await task_b()
```
Instead 1 await is faster 🔥:

```python
result = await task_c(task_a(), task_b())
```

---

## Graceful Shutdown

Always shut down the flow explicitly when finished:
- Releases resources (e.g., thread pools, processes).
- Ensures a clean exit.
- Cancels every task and block that has not finished, including a task whose decorated function is still running and a dependent still waiting for its dependencies: awaiting their futures raises `asyncio.CancelledError`. A task or block called after `shutdown()` is cancelled instead of run.
- Stops the commands of cancelled executable tasks. On `LocalExecutionBackend` a command and the processes it started get SIGTERM, then SIGKILL if they are still running after `backend.term_grace` seconds (5 by default). This also applies to a task you cancel yourself, and its future ends once its command has stopped.

At the end of your async main:

```python
await flow.shutdown()
```

The engine shuts down once. Calling `shutdown()` again waits for the shutdown already running, so it is safe to call from several places (a `finally`, a supervisor). A signal during it does not start a second one. Cancelling the caller stops only its wait; the shutdown continues.

`flow.shutdown(skip_execution_backend=True)` keeps the backends running for another engine; later `shutdown()` calls do not change that, so shut a kept backend down with its own `shutdown()`.

---

## Logging & Debugging

Enable detailed logs to diagnose issues:
```python
import logging
from radical.asyncflow.logging import init_default_logger

init_default_logger(logging.DEBUG)
```

DEBUG logs show task registration, dependencies, submission and every task
state change; INFO and above show engine lifecycle events, cancelled
components (INFO) and failed components (WARNING).

`init_default_logger` sets the logger's level to the lowest level of its
handlers, as `logging.basicConfig(level=...)` does: a handler added later
receives only records at or above that level, AsyncFlow's own included.

### Debug mode

Debug mode adds runtime type checks on the per-task engine method
`task_callbacks` (via `typeguard`). They add noticeable per-task overhead,
so they are off by default. Enable them with an environment variable set
before `radical.asyncflow` is imported:

```bash
export RADICAL_ASYNCFLOW_DEBUG=1
```

`RADICAL_DEBUG` is honoured as well; when both are set,
`RADICAL_ASYNCFLOW_DEBUG` decides, so `RADICAL_ASYNCFLOW_DEBUG=0` disables
debug mode in an environment that sets `RADICAL_DEBUG`. The values `1`,
`true`, `yes` and `on` (any case) enable it; any other value disables it.
The test suite runs in debug mode.

---

## Clean Shutdown

- Use `try`/`finally` in your async main to ensure `flow.shutdown()` is always called, even on exceptions.

---

!!! success
    - Define tasks clearly and concisely.
    - Pass tasks as arguments to express dependencies.
    - Only await at the top level.
    - Shut down cleanly.
    - Log at `DEBUG` level when needed.
