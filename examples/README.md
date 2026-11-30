# AsyncFlow Examples

This directory contains examples demonstrating different features of RADICAL AsyncFlow.

## Local Execution (built-in)

These examples use `LocalExecutionBackend` from `radical.asyncflow` and run locally without any additional dependencies.

| Example | Description |
|---------|-------------|
| [01-workflows.py](01-workflows.py) | Basic workflow with task dependencies — defines three chained function tasks and runs them concurrently. |
| [02-blocks.py](02-blocks.py) | Composite workflows using `@flow.block` — groups tasks into blocks with inter-block dependencies. |
| [03-nested_blocks.py](03-nested_blocks.py) | Nested blocks of blocks — demonstrates hierarchical workflow composition with multiple nesting levels. |
| [04-concurrent_backends.py](04-concurrent_backends.py) | Concurrent backends — registers a `LocalExecutionBackend` and a simulated AI backend on the same engine, routing `function_task` and `prompt_task` to each via the `backend=` decorator parameter. |
| [08-agentic_application.py](08-agentic_application.py) | A simple agentic application — a tool-calling agent whose model calls run as tasks on an `ai` backend and whose tool calls run as tasks on a `compute` backend. The tool calls of one reply run concurrently, a failed call goes back to the model, and two agents run as blocks that a `report` task depends on. A scripted model stands in for an LLM, so it runs offline. |

For a full agent framework built on AsyncFlow, see [Flowgentic](https://github.com/stride-research/flowgentic): it runs agents written with its own loop or with LangGraph, many per process, with tools that run as AsyncFlow or RHAPSODY tasks.

### Running

```bash
python examples/01-workflows.py
python examples/02-blocks.py
python examples/03-nested_blocks.py
python examples/04-concurrent_backends.py
python examples/08-agentic_application.py
```

## HPC Execution (requires RHAPSODY)

These examples require [RHAPSODY](https://radical-cybertools.github.io/rhapsody/) to be installed (`pip install rhapsody-py`). RHAPSODY backends [plug directly into AsyncFlow](https://radical-cybertools.github.io/rhapsody/integrations/#radical-asyncflow-integration) — see the integration guide for full details on configuration and usage.

| Example | Description |
|---------|-------------|
| [05-dask_execution_backend.py](05-dask_execution_backend.py) | Parallel data analysis using `DaskExecutionBackend` — loads a dataset and analyzes batches in parallel with Dask workers. |
| [06-dragon_execution_backend.py](06-dragon_execution_backend.py) | Dragon batch processing using `DragonExecutionBackend` — demonstrates `process_template` for single-process tasks, `process_templates` for multi-process parallel jobs, and native function execution. |
| [07-dragon_executable_dependencies.py](07-dragon_executable_dependencies.py) | HPC execution using `DragonExecutionBackend` — runs dependent executable tasks (task1 → task2 → task3) with per-task `process_template(s)` resources across concurrent workflows. |

### Running

```bash
pip install rhapsody-py
python examples/05-dask_execution_backend.py

pip install "rhapsody-py[dragon]"
dragon examples/06-dragon_execution_backend.py
dragon examples/07-dragon_executable_dependencies.py
```
