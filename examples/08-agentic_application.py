"""Agentic Application Example.

Shows how to build a simple tool-calling agent with AsyncFlow, and how agents
become parts of a workflow. An agent is a loop: the model replies with tool
calls or with an answer; each tool call runs as an AsyncFlow task; the results
go back to the model; and so on, up to a limit on model calls.

- Each model call is a function task on the ``ai`` backend, and each tool call a
  function task on the ``compute`` backend.
- The tool calls of one reply run concurrently: the agent starts all of them
  before it waits for any.
- A tool call that fails does not stop the agent: its error goes back to the
  model as the call's result. So does a call that the agent refuses to run: an
  unknown tool, or arguments that do not match the tool's schema.
- Each agent runs as a block, so several agents run side by side on one engine,
  and a task can depend on an agent as on any other task.

The application calibrates two parameters of a simulation, ``alpha`` and
``beta``, with one agent each. A last task, ``report``, depends on both agents.

The model is a scripted stand-in, so that the example runs offline, needs no
API key and gives the same answers each time. It reads and writes OpenAI chat
messages, as a real model does, so a call to an OpenAI-compatible server can
take its place without a change to the loop (see ``scripted_model``).

For a full agent framework, see Flowgentic
(https://github.com/stride-research/flowgentic): it runs agents written with its
own loop or with LangGraph, many per process, and runs their tools as AsyncFlow
or RHAPSODY tasks.

Run:
    python examples/08-agentic_application.py

It prints each agent's steps as they happen, then the report, in about 2 s.
Five simulations of 0.5 s each take 0.5 s in all, as they run at once. The two
agents' lines interleave differently from run to run; the answers do not change:

    Each model call takes 0.2 s and each simulation 0.5 s.

    [alpha] model call 1 asks for 5 tool calls
    [beta] model call 1 asks for 5 tool calls
    [alpha] 5 tool calls ran in 0.50 s
    [alpha] a call failed, the model gets: Error: ValueError: diverged at alpha=0.0
    [beta] 5 tool calls ran in 0.50 s
    [alpha] model call 2 asks for 2 tool calls
    ...
    [alpha] model call 3 answers: alpha = 1.50 (misfit 0.040)
    [beta] model call 3 answers: beta = 2.50 (misfit 0.010)

    Report, 2 agents in 1.7 s:
      alpha = 1.50 (misfit 0.040)
      beta = 2.50 (misfit 0.010)
"""

import asyncio
import json
import logging
import re
import time
from collections.abc import Awaitable, Callable
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from typing import Any

from radical.asyncflow import LocalExecutionBackend, WorkflowEngine
from radical.asyncflow.logging import init_default_logger

Message = dict[str, Any]  # an OpenAI chat message
AsyncFlowTask = Callable[..., Awaitable[Any]]  # calling it submits a task

MODEL_SECONDS = 0.2  # how long the scripted model takes to reply
SIMULATION_SECONDS = 0.5  # how long one simulation runs

SYSTEM_PROMPT = (
    "You calibrate simulation parameters. Use the simulate tool, and answer with "
    "the value that has the lowest misfit."
)
QUESTION = "Find the value of {parameter} in [{low}, {high}] with the lowest misfit."
SIMULATE_SCHEMA = {
    "type": "function",
    "function": {
        "name": "simulate",
        "description": "Run the simulation with a parameter set to a value, and "
        "return the misfit to the observations: lower is better.",
        "parameters": {
            "type": "object",
            "properties": {
                "parameter": {"type": "string"},
                "value": {"type": "number"},
            },
            "required": ["parameter", "value"],
        },
    },
}


# --- The tool and the model: plain async functions, run as AsyncFlow tasks ---


async def simulate(parameter: str, value: float) -> dict[str, float]:
    """Stand in for a simulation: return its misfit to the observations."""
    await asyncio.sleep(SIMULATION_SECONDS)
    if value <= 0:
        # Real codes fail too: the agent must carry on without this result.
        raise ValueError(f"diverged at {parameter}={value}")
    best = {"alpha": 1.3, "beta": 2.6}[parameter]  # what the agent has to find
    return {"value": value, "misfit": round((value - best) ** 2, 3)}


async def scripted_model(messages: list[Message], tools: list[dict]) -> Message:
    """Stand in for an LLM: take the chat so far, return the next assistant message.

    Its strategy: simulate a coarse grid over the range in the question, then
    two values around the best one, then answer.

    To use a real model, return the reply of an OpenAI-compatible server
    instead. Create the client inside this function: on this example's
    backends, each function task runs on an event loop of its own in a pool
    thread, and an async client kept from one call to the next fails on the
    second call with "Event loop is closed". For example:

        async with AsyncOpenAI() as client:
            reply = await client.chat.completions.create(
                model=..., messages=messages, tools=tools
            )
        return reply.choices[0].message.model_dump(exclude_none=True)
    """
    await asyncio.sleep(MODEL_SECONDS)
    parameter, low, high = _read_question(messages)
    turn = sum(m["role"] == "assistant" for m in messages)
    results = _results(messages)
    if turn == 0:
        values = [low + i * (high - low) / 4 for i in range(5)]
    elif turn == 1:
        best = min(results, key=lambda r: r["misfit"])["value"]
        values = [best - (high - low) / 8, best + (high - low) / 8]
    else:
        best = min(results, key=lambda r: r["misfit"])
        answer = f"{parameter} = {best['value']:.2f} (misfit {best['misfit']:.3f})"
        return {"role": "assistant", "content": answer}
    calls = [
        {
            "id": f"call-{turn}-{i}",
            "type": "function",
            "function": {
                "name": "simulate",
                "arguments": json.dumps({"parameter": parameter, "value": value}),
            },
        }
        for i, value in enumerate(values)
    ]
    return {"role": "assistant", "content": None, "tool_calls": calls}


def _read_question(messages: list[Message]) -> tuple[str, float, float]:
    """Pick the parameter and its range out of the question.

    A real model reads the question; the stand-in only needs these three fields.
    """
    question = next(m["content"] for m in messages if m["role"] == "user")
    match = re.search(r"of (\w+) in \[(.+), (.+)\]", question)
    if match is None:
        raise ValueError(f"the scripted model cannot read {question!r}")
    parameter, low, high = match.groups()
    return parameter, float(low), float(high)


def _results(messages: list[Message]) -> list[dict]:
    """Return the results of the tool calls that succeeded so far."""
    return [
        json.loads(m["content"])
        for m in messages
        if m["role"] == "tool" and not m["content"].startswith("Error")
    ]


async def report(*answers: str) -> str:
    """Stand in for the workflow's next step, which needs every agent's answer."""
    return "\n".join(f"  {answer}" for answer in answers)


# --- The agent loop ---


class ModelCallLimitError(RuntimeError):
    """The agent did not answer within its limit on model calls."""


class RefusedToolCallError(Exception):
    """A tool call that the agent does not run; the model gets the reason."""


@dataclass(frozen=True)
class Tool:
    """A tool the model can call: the schema the model sees, the task that runs it."""

    schema: dict[str, Any]
    task: AsyncFlowTask


@dataclass(frozen=True)
class AgentLoop:
    """A tool-calling agent: its model, its tools, its prompt and its limit."""

    call_model: AsyncFlowTask
    tools: dict[str, Tool]
    system_prompt: str
    max_model_calls: int = 5
    log: Callable[[str], None] = print  # where the agent reports its steps

    async def run(self, name: str, question: str) -> str:
        """Ask the model, run the tool calls of its reply, repeat until it answers."""
        messages: list[Message] = [
            {"role": "system", "content": self.system_prompt},
            {"role": "user", "content": question},
        ]
        schemas = [tool.schema for tool in self.tools.values()]
        for n in range(1, self.max_model_calls + 1):
            # A copy: AsyncFlow keeps a task's arguments, and the chat grows.
            reply = await self.call_model(list(messages), schemas)
            messages.append(reply)
            calls = reply.get("tool_calls") or []
            if not calls:
                self.log(f"[{name}] model call {n} answers: {reply['content']}")
                return reply["content"]

            self.log(f"[{name}] model call {n} asks for {len(calls)} tool calls")
            start = time.perf_counter()
            # gather starts every call before it waits for any: the calls of one
            # reply run as concurrent tasks, not one after the other.
            results = await asyncio.gather(*(self._run_tool(c) for c in calls))
            messages.extend(results)
            elapsed = time.perf_counter() - start
            self.log(f"[{name}] {len(calls)} tool calls ran in {elapsed:.2f} s")
            for result in results:
                if result["content"].startswith("Error"):
                    self.log(
                        f"[{name}] a call failed, the model gets: {result['content']}"
                    )
        raise ModelCallLimitError(
            f"{name} reached its limit of {self.max_model_calls} model calls "
            "without an answer"
        )

    async def _run_tool(self, call: Message) -> Message:
        """Run one tool call as an AsyncFlow task and return its result message."""
        try:
            task, args = self._check(call)
        except RefusedToolCallError as exc:
            return _tool_result(call, f"Error: {exc}")
        future = task(**args)  # calling a task submits it
        # Wait rather than await: a tool task cancelled on its own is a failed
        # call for the model. Cancelling the agent's block still stops the agent.
        await asyncio.wait([future])
        if future.cancelled():
            return _tool_result(call, "Error: the task was cancelled")
        error = future.exception()  # the exception the tool raised, if any
        if error is not None:
            return _tool_result(call, f"Error: {type(error).__name__}: {error}")
        return _tool_result(call, json.dumps(future.result()))

    def _check(self, call: Message) -> tuple[AsyncFlowTask, dict[str, Any]]:
        """Check a tool call against its tool's schema, before any task runs.

        A model can send anything. The check also keeps the model's argument
        names apart from AsyncFlow's own call keywords, such as
        ``task_description``, which a task would take as its own.
        """
        function = call.get("function") or {}
        name = function.get("name")
        tool = self.tools.get(name)
        if tool is None:
            raise RefusedToolCallError(
                f"{name!r} is not a tool; the tools are {', '.join(self.tools)}"
            )
        try:
            args = json.loads(function.get("arguments") or "{}")
        except json.JSONDecodeError as exc:
            raise RefusedToolCallError(
                f"the arguments are not valid JSON: {exc}"
            ) from None
        parameters = tool.schema["function"]["parameters"]
        allowed = set(parameters["properties"])
        required = set(parameters.get("required", ()))
        if not isinstance(args, dict) or not required <= args.keys() <= allowed:
            raise RefusedToolCallError(
                f"{name} takes an object with {', '.join(sorted(allowed))}, "
                f"of which {', '.join(sorted(required))} are required"
            )
        return tool.task, args


def _tool_result(call: Message, content: str) -> Message:
    """Return the message that gives a tool call's result to the model."""
    return {"role": "tool", "tool_call_id": call.get("id"), "content": content}


# --- The application ---


async def main() -> None:
    init_default_logger(logging.WARNING)

    # One thread per simulation that the two agents can ask for at once. These
    # simulations only sleep: Python code that computes holds the GIL, so give
    # it processes (a ProcessPoolExecutor), executable tasks or an HPC backend.
    compute = await LocalExecutionBackend(ThreadPoolExecutor(10), name="compute")
    ai = await LocalExecutionBackend(ThreadPoolExecutor(2), name="ai")
    flow = await WorkflowEngine.create(backend=[compute, ai])
    try:
        simulate_task = flow.function_task(simulate, backend="compute")
        agent = AgentLoop(
            # A function task, not a prompt_task: a prompt task sends one prompt
            # string to an AI backend and returns its text, while a tool-calling
            # model takes the whole chat and the tool schemas.
            call_model=flow.function_task(scripted_model, backend="ai"),
            tools={"simulate": Tool(SIMULATE_SCHEMA, simulate_task)},
            system_prompt=SYSTEM_PROMPT,
        )
        write_report = flow.function_task(report, backend="compute")

        # A block: the agent's model and tool calls are its tasks, and its
        # future can be a dependency, as a task's can.
        @flow.block
        async def calibrate(parameter: str, low: float, high: float) -> str:
            question = QUESTION.format(parameter=parameter, low=low, high=high)
            return await agent.run(parameter, question)

        print(
            f"Each model call takes {MODEL_SECONDS} s and each simulation "
            f"{SIMULATION_SECONDS} s.\n"
        )
        start = time.perf_counter()
        alpha = calibrate("alpha", 0.0, 4.0)
        beta = calibrate("beta", 1.0, 5.0)
        # Called with the agents' futures, not their answers: AsyncFlow starts
        # the report when both agents have answered.
        summary = await write_report(alpha, beta)
        elapsed = time.perf_counter() - start
        print(f"\nReport, 2 agents in {elapsed:.1f} s:\n{summary}")
    finally:
        await flow.shutdown()


if __name__ == "__main__":
    asyncio.run(main())
