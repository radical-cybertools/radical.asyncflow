# flake8: noqa
from __future__ import annotations

import asyncio
import inspect
import logging
import os
import shlex
import signal
import threading
import time
import uuid
import weakref
from collections import defaultdict, deque
from contextlib import asynccontextmanager, nullcontext
from contextvars import ContextVar
from functools import wraps
from itertools import count
from pathlib import Path
from typing import (
    TYPE_CHECKING,
    Any,
    AsyncIterator,
    Callable,
    Mapping,
    Optional,
    Union,
)

import typeguard

from .backends import NoopExecutionBackend
from .backends import LocalExecutionBackend
from .data import InputFile, OutputFile
from .errors import DependencyFailureError
from .utils import get_next_uid
from .utils import get_event_loop_or_raise
from .utils import observed_attributes

if TYPE_CHECKING:
    from rhapsody.telemetry.manager import TelemetryManager

TASK = "task"
BLOCK = "block"
FUNCTION = "function"
EXECUTABLE = "executable"
PROMPT = "prompt"

logger = logging.getLogger(__name__)

# The engine each policy serves, by id(policy), until the engine gives it back
# (see WorkflowEngine._unbind_policy); the engine keeps its policy alive
_POLICY_ENGINES: "weakref.WeakValueDictionary[int, WorkflowEngine]" = (
    weakref.WeakValueDictionary()
)
# The tasks engines collected without a shutdown left in their policies, by
# id(policy): (finalizer of the policy, [(weak policy, held, dispatched)]), given
# back when the policy is used again, and forgotten when the policy is collected
_ABANDONED: dict = {}
# Registration order for policies, across engines, so a policy used by one engine
# after another never sees the same order twice
_SEQUENCE = count()


def _untraced(policy: Any) -> Any:
    """The policy itself when given another engine's tracing proxy (its ``_policy`` with
    telemetry on), so the one-engine-per-policy check sees the policy."""
    if getattr(type(policy), "_trace_proxy", False):
        return policy._trace_inner
    return policy


def _abandon(policy_ref: Any, held: set, dispatched: set) -> None:
    """Called when an engine is collected: notes the tasks its policy still holds."""
    policy = policy_ref()
    if policy is None or not (held or dispatched):
        return
    if id(policy) not in _ABANDONED:
        _ABANDONED[id(policy)] = (
            weakref.finalize(policy, _ABANDONED.pop, id(policy), None),
            [],
        )
    _ABANDONED[id(policy)][1].append((policy_ref, held, dispatched))


def _debug_enabled(environ: Mapping[str, str] = os.environ) -> bool:
    """Debug mode: ``RADICAL_ASYNCFLOW_DEBUG`` if set, else ``RADICAL_DEBUG``.

    The specific variable takes precedence, so ``RADICAL_ASYNCFLOW_DEBUG=0``
    disables debug mode even when ``RADICAL_DEBUG`` is set.  Values ``1``,
    ``true``, ``yes`` and ``on`` (any case) enable it; anything else disables it.
    """
    for name in ("RADICAL_ASYNCFLOW_DEBUG", "RADICAL_DEBUG"):
        if name in environ:
            return environ[name].strip().lower() in ("1", "true", "yes", "on")
    return False


# Runtime type checks on per-task methods only in debug mode (read at import).
_debug_typechecked = typeguard.typechecked if _debug_enabled() else (lambda f: f)


class _ThreadSafeFuture:
    """A component future as handed to a backend's ``service_callback``.

    A service callback may resolve the future from a thread of its own (the
    RADICAL-Pilot backend waits for the service in a daemon thread).  asyncio
    futures are not thread-safe, and resolving one off the loop thread would not
    wake the run loop, which sleeps until woken: ``set_result`` and
    ``set_exception`` called from another thread are moved onto the loop thread,
    and dropped there if the future has been resolved in the meantime (cancelled
    at shutdown, say).  Other attribute reads go to the future itself; its other
    methods, ``cancel`` included, are not thread-safe.
    """

    __slots__ = ("_fut", "_loop", "_loop_thread_id")

    def __init__(self, fut: asyncio.Future, loop, loop_thread_id: int) -> None:
        self._fut = fut
        self._loop = loop
        self._loop_thread_id = loop_thread_id

    def __getattr__(self, name: str) -> Any:
        return getattr(self._fut, name)

    def set_result(self, result: Any) -> None:
        self._resolve(self._fut.set_result, result)

    def set_exception(self, exception: BaseException) -> None:
        self._resolve(self._fut.set_exception, exception)

    def _resolve(self, setter: Callable[[Any], None], value: Any) -> None:
        if threading.get_ident() == self._loop_thread_id:
            setter(value)
        else:
            self._loop.call_soon_threadsafe(self._resolve_pending, setter, value)

    def _resolve_pending(self, setter: Callable[[Any], None], value: Any) -> None:
        if not self._fut.done():  # it may have been resolved in the meantime
            setter(value)


def _log_shutdown_failure(task: asyncio.Task) -> None:
    """Log a failed or cancelled shutdown, even if nobody is waiting for it.

    A shutdown started by a signal or an engine error has no caller to receive its
    outcome, so this log line can be the only trace of backends left running.
    """
    if task.cancelled():
        logger.error(
            "Engine shutdown was cancelled; backends may still be running. "
            "Call shutdown() again to retry."
        )
    elif task.exception() is not None:
        logger.error(
            "Engine shutdown failed; backends may still be running. "
            "Call shutdown() again to retry.",
            exc_info=task.exception(),
        )


class _ComponentFuture(asyncio.Future):
    """Future of a task or block, as returned when it is called.

    `cancel()` is a method of the class, not a patch on each future: it adds no memory
    per future, and a reference bound before the component registers, such as
    `loop.call_later(t, fut.cancel)`, behaves like one bound after it.
    """

    __slots__ = ()

    # Set while a backend cancel is in flight or has been accepted; see cancel()
    _cancel_sent = False

    def cancel(self, *args, **kwargs):
        """Cancels the component, on the execution backend if it runs there.

        A task running on the backend is cancelled there, and the backend reports
        the cancellation through `task_callbacks`. Any other component is cancelled
        here. One being submitted is also cancelled on its backend, once `submit`
        returns. One that has not registered also has its registration cancelled, so
        it never registers and an executable or prompt task's body stops.
        """
        engine = self._engine
        if not self.done() and hasattr(self, TASK) and self.uid in engine.running:
            # NOTE: Returning True means cancellation was requested/scheduled,
            # but not guaranteed.
            # This follows asyncio.Future.cancel() behavior, which is best-effort.
            # Actual cancellation is handled asynchronously by the backend and
            # delivered to the WorkflowEngine via callbacks only.
            # Sent once: a block cancel cascades to its members, and a running
            # member is also cancelled through the future the block body
            # awaits, so it would be cancelled twice. One send saves a backend
            # round trip and a second CANCELED report. A send that fails, or
            # cannot start, is forgotten, so a later cancel retries it.
            if self._cancel_sent:
                return True
            logger.info(
                f"Cancellation requested for {self.uid} "
                "('running') from the execution backend"
            )
            self._cancel_on_backend()
            return True

        logger.info(f"Cancellation requested for {self.uid} (pending) locally")
        if not self._cancel_locally(*args, **kwargs):
            return False
        if hasattr(self, TASK):
            # No handler reports a task cancelled here: release its dependents.
            # Blocks and services do it in their done callback.
            engine._on_done(self.uid)
        registration = getattr(self, "_registration", None)
        if registration is not None:
            registration.cancel()
            # A registration cancelled before it started never runs its finally.
            engine._pending_registrations.discard(self)
        if hasattr(self, TASK) and self.uid in engine.resolved:
            # Resolved but not running: submit is in flight. A backend that holds
            # the task must hear of this or the task runs on, but one that does not
            # hold it yet may raise, as Dragon does. run() sends it when submit
            # returns.
            engine._pending_cancels.add(self)
        return True

    def _cancel_on_backend(self) -> None:
        """Sends the cancel to the backend the task was submitted to (see submit)."""
        engine = self._engine
        backend = engine._backends[
            self.task.get("target_backend") or engine._default_backend_name
        ]
        self._cancel_sent = True
        send = self._send_cancel(backend)
        try:
            asyncio.create_task(send)  # non-blocking
        except RuntimeError:  # no running loop: nothing was sent
            send.close()
            self._cancel_sent = False
            raise

    async def _send_cancel(self, backend) -> None:
        """Sends the cancel; forgets one that failed, so a later cancel() retries it.

        A coroutine, not a done callback on the task: a callback costs a context, a
        bound method and a handle per cancel, which a burst of cancels pays in
        collections.
        """
        accepted = False
        try:
            accepted = await backend.cancel_task(self.uid)
        except Exception as e:
            logger.warning("Cancelling %s on its backend failed: %r", self.uid, e)
        else:
            if accepted is False and self.cancelled():
                # Cancelled during submit: the future says CANCELLED, so say it here
                logger.info(
                    "Backend refused to cancel %s, which was cancelled during submit:"
                    " it may still run",
                    self.uid,
                )
        finally:
            if accepted is False:
                self._cancel_sent = False

    def _cancel_locally(self, *args, **kwargs):
        """Cancels the future, with state CANCELLED set before its done callbacks
        run."""
        cancelled = super().cancel(*args, **kwargs)
        if cancelled:
            self.state = "CANCELLED"
        return cancelled


class WorkflowEngine:
    """An asynchronous workflow manager that uses asyncio event loops and coroutines to
    manage and execute workflow components (blocks and/or tasks) within Directed Acyclic
    Graph (DAG) or Chain Graph (CG) structures.

    This class provides async/await operations and handles task dependencies,
    input/output data staging, and execution.

    Attributes:
        loop (asyncio.AbstractEventLoop): The asyncio event loop (current running loop).
        backend: The execution backend used for task execution.
        dry_run (bool): Indicates whether the engine is in dry-run mode.
    """

    @typeguard.typechecked
    def __init__(
        self,
        backend: Any = None,
        dry_run: bool = False,
        implicit_data: bool = True,
        uid: Optional[str] = None,
        work_dir: Optional[str] = None,
        *,
        policy: Any = None,
    ) -> None:
        """Initialize the WorkflowEngine (sync part only).

        Note: This is a private constructor. Use WorkflowEngine.create() instead.

        Args:
            backend: Execution backend (required, pre-validated)
            dry_run: Whether to run in dry-run mode
            implicit_data: Whether to enable implicit data dependency linking
            uid: Optional unique identifier for this engine. Defaults to
                ``asyncflow.session.{hex8}`` (UUID-based).
            work_dir: Working directory for output files (default: cwd)
            policy: Optional ready-queue policy (see ``radical.asyncflow.policies``)
        """
        # Get the current running loop - assume it exists
        self.loop = get_event_loop_or_raise("WorkflowEngine")
        policy = _untraced(policy)
        if policy is not None:
            self._check_policy(policy)

        self.uid = uid or f"asyncflow.session.{uuid.uuid4().hex[:8]}"
        self.work_dir = work_dir or os.getcwd()
        # Per-engine ContextVar avoids cross-engine context leakage in shared coroutines,
        # while asyncio still propagates it across create_task/gather branches.
        self._workflow_id_ctx: ContextVar[str | None] = ContextVar(
            f"asyncflow_workflow_id.{self.uid}", default=None
        )

        # Normalize backend: accept a single backend or a list of backends
        if not isinstance(backend, list):
            backend = [backend]
        self._backends: dict = {}
        # backend name -> (supports implicit, supports explicit) data linking
        self._data_linking: dict[str, tuple[bool, bool]] = {}
        for b in backend:
            self._attach_backend(b)
        self._default_backend_name: str = backend[0].name
        # The data-linking hooks are called on the default backend, so gate them
        # by its capabilities. Read once here, not per task.
        self._links_implicit_data, self._links_explicit_data = self._data_linking[
            self._default_backend_name
        ]

        # Initialize core attributes
        self.running: set[str] = set()
        self.components = {}
        self.resolved = set()
        self.dependencies = {}
        self.dry_run = dry_run
        self.queue = asyncio.Queue()
        self.implicit_data_mode = implicit_data

        # Optimization: Track component state changes
        self._ready_queue = deque()
        self._dependents_map = defaultdict(set)
        self._dependency_count = {}
        # The idle run loop awaits this future; _kick() resolves it when a
        # component becomes ready.  None while the run loop is busy.
        self._wakeup: Optional[asyncio.Future] = None
        # Backend callbacks arriving on other threads are moved to this one.
        self._loop_thread_id = threading.get_ident()
        # The policy; the tasks it holds (ready, not dispatched); the tasks it
        # dispatched that the backend has not reported yet; and whether it changed
        # since the run loop last called dispatch(): a task left it, or that
        # dispatch() returned tasks
        self._policy = policy
        # Its key in _POLICY_ENGINES: start_telemetry() may wrap the policy
        self._policy_id = id(policy)
        self._held: set[str] = set()
        self._dispatched: set[str] = set()
        # the policy's tasks in the submit the run loop awaits: resolved already,
        # but not yet taken by the backend
        self._submitting: frozenset[str] = frozenset()
        self._changed = False

        # Block task registry: uid -> asyncio.Task for running execute_block coroutines
        self._block_asyncio_tasks: dict[str, asyncio.Task] = {}
        # Block member registry: block_uid -> set of component UIDs registered within it
        self._block_members: dict[str, set[str]] = {}
        # Futures of components whose registration task has not finished, which
        # self.components does not hold yet; shutdown cancels them
        self._pending_registrations: set[asyncio.Future] = set()
        # Futures of tasks cancelled while submit was in flight, whose backends are
        # told when it returns
        self._pending_cancels: set[_ComponentFuture] = set()

        self.task_states_map = self.backend.get_task_states_map()

        # Define decorators
        self.block = self._register_decorator(comp_type=BLOCK)
        self.function_task = self._register_decorator(
            comp_type=TASK, task_type=FUNCTION
        )
        self.executable_task = self._register_decorator(
            comp_type=TASK, task_type=EXECUTABLE
        )
        self.prompt_task = self._register_decorator(comp_type=TASK, task_type=PROMPT)

        # Initialize async task references (will be set in _start_async_components)
        self._run_task = None
        self._shutdown_event = asyncio.Event()  # Added shutdown signal
        # The one shutdown every shutdown() call joins, and its first call's argument
        self._shutdown_task: asyncio.Task | None = None
        self._shutdown_skips_backends = False

        # Telemetry (opt-in via start_telemetry(), None = disabled, zero cost)
        self._telemetry = None
        self._tel_make_event = None  # cached to avoid per-call import lookup
        self._tel_events: dict = {}  # cached event classes: name -> class
        self._task_submit_times: dict[str, float] = {}
        self._task_start_times: dict[str, float] = {}

        self._setup_signal_handlers()
        if policy is not None:
            _POLICY_ENGINES[id(policy)] = self
            try:  # a policy that cannot be weakly referenced is not tracked
                policy_ref = weakref.ref(policy)
            except TypeError:
                pass
            else:
                weakref.finalize(
                    self, _abandon, policy_ref, self._held, self._dispatched
                )

    @staticmethod
    def _check_policy(policy: Any) -> None:
        """Checks the policy's operations, and that no other engine uses it.

        A policy holds the tasks of one engine: another engine would get them from
        its dispatch. It is free again once its engine has shut down and holds no
        task the backend still runs, or once that engine's loop has closed.
        """
        missing = [
            op
            for op in ("enqueue", "dispatch", "release", "runnable")
            if not callable(getattr(policy, op, None))
        ]
        if missing:
            raise TypeError(f"policy {policy!r} lacks the operations {missing}")
        finalizer, abandoned = _ABANDONED.pop(id(policy), (None, ()))
        if finalizer is not None:
            finalizer.detach()
        for policy_ref, held, dispatched in abandoned:
            if policy_ref() is policy:  # an engine collected without a shutdown
                for uid in [*held, *dispatched]:
                    try:  # nothing reports them: they count as never run
                        policy.release(uid, None)
                    except Exception:
                        logger.exception("Policy %r failed to release %s", policy, uid)
        other = _POLICY_ENGINES.get(id(policy))
        if other is None:
            return
        if other.loop.is_closed():
            other._release_policy(state=None)  # nothing more reports to it
            return
        raise ValueError(
            f"policy {policy!r} serves engine {other.uid} until it has shut down "
            "and its backend has reported its tasks: give each engine its own"
        )

    @property
    def backend(self):
        """Return the default execution backend."""
        return self._backends[self._default_backend_name]

    @property
    def is_shutting_down(self) -> bool:
        """True once shutdown() has been called (by the caller, a signal or an engine
        error).

        It stays True after the shutdown has finished: an engine is never restarted.
        """
        return self._shutdown_task is not None or self._shutdown_event.is_set()

    @property
    def telemetry(self) -> TelemetryManager | None:
        """The TelemetryManager from the latest start_telemetry() call, or None.

        This is the manager the engine emits its events into.
        """
        return self._telemetry

    def _attach_backend(self, backend) -> None:
        """Attach a backend to this engine, setting its work directory.

        Sets backend._work_dir to {work_dir}/{uid} so capture_stdio files land in a per-
        engine subdirectory. Backends may be reused across engines sequentially.
        """
        backend._work_dir = os.path.join(self.work_dir, self.uid)
        os.makedirs(backend._work_dir, exist_ok=True)
        backend.is_attached = True
        backend.attached_to.append(self.uid)
        self._backends[backend.name] = backend
        # Backends predating the capability attributes are treated as non-linking.
        self._data_linking[backend.name] = (
            bool(getattr(backend, "supports_implicit_data_linking", False)),
            bool(getattr(backend, "supports_explicit_data_linking", False)),
        )
        implicit, explicit = self._data_linking[backend.name]
        if not implicit:
            logger.debug(
                "Backend {} does not support implicit data linking; "
                "skipping it for all its tasks".format(backend.name)
            )
        if not explicit:
            logger.debug(
                "Backend {} does not support explicit data linking; "
                "skipping it for all its tasks".format(backend.name)
            )
        backend.register_callback(self.task_callbacks)

    async def start_telemetry(
        self,
        resource_poll_interval: float = 5.0,
        checkpoint_interval: float | None = None,
        checkpoint_path: str | None = None,
        span_processors: list | None = None,
        metric_readers: list | None = None,
        resource: object | None = None,
        policy_starve_after: float | None = 60.0,
    ) -> Any:
        """Create and start a RHAPSODY TelemetryManager for this workflow engine.

        Mirrors Session.start_telemetry(): creates the manager, wires all
        registered backends (silently skipping LocalExecutionBackend and
        NoopExecutionBackend which have no adapter), starts the async dispatch
        loop, and returns the manager.

        Args:
            resource_poll_interval: Seconds between resource metric polls (default: 5.0).
            checkpoint_interval:    Seconds between periodic metric+span flushes to disk.
                                    None = no periodic flush (file still written at stop).
            checkpoint_path:        Directory for the JSONL checkpoint file.
                                    None = no file output.
            span_processors:        Optional list of OTel SpanProcessor instances added to
                                    RHAPSODY's TracerProvider alongside the internal
                                    SpanBuffer. Callers own exporter construction.
            metric_readers:         Optional list of OTel MetricReader instances added to
                                    RHAPSODY's MeterProvider alongside InMemoryMetricReader.
            resource:               Optional ``opentelemetry.sdk.resources.Resource``.
                                    When None, ``Resource.create()`` reads
                                    ``OTEL_SERVICE_NAME`` from the environment automatically.
            policy_starve_after:    With a policy: seconds the oldest waiting task may
                                    wait while younger ones are dispatched before
                                    ``asyncflow.TaskStarving``. None = never.

        With a policy, the engine also emits the policy's decisions (see
        ``radical.asyncflow.policy_telemetry``) by tracing the policy from now on.

        Returns:
            The active TelemetryManager instance.
        """
        from rhapsody.telemetry.manager import TelemetryManager  # noqa: PLC0415

        self._telemetry = TelemetryManager(
            session_id=self.uid,
            checkpoint_interval=checkpoint_interval,
            checkpoint_path=checkpoint_path,
            span_processors=span_processors,
            metric_readers=metric_readers,
            resource=resource,
        )

        for backend in self._backends.values():
            self._telemetry.attach_backend(
                backend,
                session_id=self.uid,
                backend_name=backend.name,
                interval=resource_poll_interval,
            )

        await self._telemetry.start()

        self._telemetry.register_span_enricher(
            lambda event: (
                {"asyncflow.workflow_id": event.attributes["asyncflow.workflow_id"]}
                if isinstance(event.attributes, dict)
                and "asyncflow.workflow_id" in event.attributes
                else {}
            )
        )

        from rhapsody.telemetry.events import (  # noqa: PLC0415
            TaskCanceled,
            TaskCompleted,
            TaskCreated,
            TaskFailed,
            TaskQueued,
            TaskStarted,
            TaskSubmitted,
            define_event,
            make_event,
        )

        # asyncflow.TaskResolved is DAG-specific — not a RHAPSODY core event.
        # Defined here with define_event so RHAPSODY stays unaware of DAG semantics.
        TaskResolved = define_event("asyncflow.TaskResolved")

        self._tel_make_event = make_event
        self._tel_events = {
            "TaskCreated": TaskCreated,
            "TaskQueued": TaskQueued,
            "asyncflow.TaskResolved": TaskResolved,
            "TaskSubmitted": TaskSubmitted,
            "TaskStarted": TaskStarted,
            "TaskCompleted": TaskCompleted,
            "TaskFailed": TaskFailed,
            "TaskCanceled": TaskCanceled,
        }

        # Trace the policy only now: without telemetry the engine calls it directly,
        # so the policy events cost nothing then.
        if self._policy is not None:
            from .policy_telemetry import TracedPolicy, policy_events  # noqa: PLC0415

            self._tel_events.update(policy_events())
            if isinstance(self._policy, TracedPolicy):
                # Started again: keep what the proxy knows of the tasks in the policy
                self._policy._trace_rebind(
                    self._emit,
                    default_backend=self._default_backend_name,
                    starve_after=policy_starve_after,
                )
            else:

                def submits(desc: dict) -> bool:
                    # What _dispatch() submits of what the policy dispatched
                    uid = desc["uid"]
                    return (
                        uid in self._held and not self.components[uid]["future"].done()
                    )

                traced = TracedPolicy(
                    self._policy,
                    self._emit,
                    default_backend=self._default_backend_name,
                    starve_after=policy_starve_after,
                    submits=submits,
                )
                described = {
                    uid: self.components[uid]["description"]
                    for uid in (*self._held, *self._dispatched)
                    if uid in self.components
                }
                traced._trace_adopt(
                    held={u: described[u] for u in self._held if u in described},
                    inflight={
                        u: described[u] for u in self._dispatched if u in described
                    },
                )
                self._policy = traced
            self._policy._trace_emit_layout()

        return self._telemetry

    def _emit(
        self,
        event_name: str,
        *,
        task_id: str,
        backend: str = None,
        workflow_id: str | None = None,
        **kwargs,
    ) -> None:
        """Emit a telemetry event by name.

        The event names the backend the task is routed to (its ``backend=``, else the
        default backend) unless ``backend`` is given. No-op when telemetry is disabled.
        """
        if self._telemetry is None:
            return
        if backend is None and task_id in self.components:
            backend = self.components[task_id]["description"].get("target_backend")
        if "event_time" not in kwargs:
            kwargs["event_time"] = time.time()
        if workflow_id is not None:
            kwargs.setdefault("attributes", {})["asyncflow.workflow_id"] = workflow_id
        self._telemetry.emit(
            self._tel_make_event(
                self._tel_events[event_name],
                session_id=self._telemetry._session_id,
                backend=backend or self._default_backend_name,
                task_id=task_id,
                **kwargs,
            )
        )

    @asynccontextmanager
    async def workflow_scope(
        self, workflow_id: str | None = None
    ) -> AsyncIterator[str]:
        """Tag all tasks registered inside this scope with a shared workflow_id.

        Also creates an OTel workflow span (when telemetry is active) so that task spans
        registered inside become structural children in the trace hierarchy.

        Args:
            workflow_id: Explicit id for this workflow instance.
                If omitted, a short UUID is generated automatically.

        Yields:
            The workflow_id string in use.
        """
        wid = workflow_id or f"wf-{uuid.uuid4().hex[:8]}"
        token = self._workflow_id_ctx.set(wid)
        try:
            scope = (
                self._telemetry.span_scope("workflow", {"asyncflow.workflow_id": wid})
                if self._telemetry is not None
                else nullcontext()
            )
            with scope:
                yield wid
        finally:
            self._workflow_id_ctx.reset(token)

    def _setup_signal_handlers(self):
        """Register signal handlers for graceful shutdown on SIGHUP, SIGTERM, and
        SIGINT.

        Signal handlers can only be installed on a loop running in the main thread;
        elsewhere registration is skipped and the engine runs without them.
        """
        if threading.current_thread() is not threading.main_thread():
            logger.warning(
                "running on a non-main-thread event loop; signal handlers not "
                "installed - host process must manage shutdown"
            )
            return

        signals = (signal.SIGHUP, signal.SIGTERM, signal.SIGINT)
        for sig in signals:
            try:
                self.loop.add_signal_handler(
                    sig,
                    lambda s=sig: asyncio.create_task(
                        self._handle_shutdown_signal(s), name=f"{sig.name}-task"
                    ),
                )
                logger.debug(f"Registered signal handler for {sig.name}")
            except NotImplementedError:
                logger.exception(f"Signal {sig.name} not supported on this platform")

    async def _handle_shutdown_signal(
        self, sig: signal.Signals, source: str = "external"
    ):
        """Handle received signals by initiating a graceful shutdown.

        This starts the shutdown, or finds the one already running, and returns at
        once: nobody awaits a signal's task, and the run loop's error path calls this
        from the run task, which the shutdown itself waits for. A failure is logged by
        the shutdown task.

        Args:
            sig: The signal received (e.g., SIGHUP, SIGTERM, SIGINT)
        """
        if self.is_shutting_down:
            logger.info(
                f"Received {source} signal ({sig.name}); shutdown already started"
            )
        else:
            logger.info(
                f"Received {source} shutdown signal ({sig.name}), "
                "initiating graceful shutdown"
            )

        self._request_shutdown()

    @classmethod
    async def create(
        cls,
        backend: Any = None,
        dry_run: bool = False,
        implicit_data: bool = True,
        uid: Optional[str] = None,
        work_dir: Optional[str] = None,
        *,
        policy: Any = None,
    ) -> "WorkflowEngine":
        """Factory method to create and initialize a WorkflowEngine.

        Args:
            backend: Execution backend. If None and dry_run=True,
                     uses NoopExecutionBackend
            dry_run: Whether to run in dry-run mode
            implicit_data: Whether to enable implicit data dependency linking
            uid: Optional unique identifier for this engine. Defaults to
                ``asyncflow.session.{hex8}`` (UUID-based).
            work_dir: Working directory for output files (default: cwd)
            policy: Optional ready-queue policy, for example ``FifoPolicy(64)``
                (see ``radical.asyncflow.policies``). Without one, every ready
                task goes to the backend at once and the backend's own queue
                decides the order. With one, the engine holds ready tasks in the
                policy and submits those it dispatches. Blocks and services
                bypass it. A policy serves one engine at a time.

        Returns:
            WorkflowEngine: Fully initialized workflow engine

        Example:
            engine = await WorkflowEngine.create(dry_run=True)
        """
        policy = _untraced(policy)
        if policy is not None:  # before a backend is set up for nothing
            cls._check_policy(policy)
        # Setup and validate backend first
        validated_backend = await cls._setup_execution_backend(backend, dry_run)

        # Create instance with validated backend
        instance = cls(
            backend=validated_backend,
            dry_run=dry_run,
            implicit_data=implicit_data,
            uid=uid,
            work_dir=work_dir,
            policy=policy,
        )

        # Initialize async components
        await instance._start_async_components()

        return instance

    @staticmethod
    async def _setup_execution_backend(backend, dry_run: bool):
        """Setup and validate the execution backend.

        Normalizes backend to a list so WorkflowEngine always works with a
        registry of named backends.  A single backend or ``None`` are both
        accepted for backward compatibility.
        """
        if backend is None:
            if dry_run:
                b = NoopExecutionBackend()
            else:
                logger.warning(
                    "No execution backend provided, and dry_run is False. Defaulting to LocalExecutionBackend"
                )
                b = await LocalExecutionBackend()
            return [b]

        # Normalize single backend → list
        if not isinstance(backend, list):
            backend = [backend]
        return backend

    async def _start_async_components(self):
        """Start internal async components (run and submit tasks)."""
        self._run_task = asyncio.create_task(self.run(), name="run-component")

        comps = [self._run_task.get_coro().__name__]

        for comp in comps:
            logger.debug(f"Started {comp} component")

    def _update_dependency_tracking(self, comp_uid: str) -> bool:
        """Update dependency tracking structures for a component.

        Returns:
            bool: True if the component is ready (appended to the ready queue).
        """
        # A dependency is unresolved while its future is pending; _on_done
        # releases the dependents registered here when it resolves.
        unresolved_count = 0
        for dep in self.dependencies[comp_uid]:
            dep_uid = dep["uid"]
            if not self.components[dep_uid]["future"].done():
                unresolved_count += 1
                # Track reverse dependencies
                self._dependents_map[dep_uid].add(comp_uid)

        self._dependency_count[comp_uid] = unresolved_count

        # If no dependencies, add to ready queue
        if unresolved_count == 0:
            self._ready_queue.append(comp_uid)
            return True
        return False

    def _register_decorator(self, comp_type: str, task_type: Optional[str] = None):
        """Create a decorator factory for registering workflow components.

        This method creates a decorator that can be used to register functions
        as workflow components (tasks or blocks). The decorator handles task
        description extraction, merging of definition-time and call-time parameters,
        and component registration.

        Args:
            comp_type (str): The type of component to register (e.g., "task", "block").
            task_type (Optional[str]): The specific task type for task components
                (e.g., "executable", "function"). Not used for block components.
                Defaults to None.

        Returns:
            Callable: A decorator factory function that accepts optional parameters:
                - possible_func (Union[Callable, None]): The function to decorate,
                  or None if decorator is called with parameters.
                - service (bool): Whether the component should be treated as a service.
                    Defaults to False.
                - backend (str): Name of the backend the task is routed to. Defaults
                    to the default backend.

        Raises:
            TypeError: If service parameter is not a boolean, if the decorated object
                is not callable, or if task_description default value is not a dict.
            ValueError: If backend is not the name of one of the engine's backends.

        Example:
            >>> # Create task decorator
            >>> task_decorator = engine._register_decorator("task", "executable")
            >>>
            >>> # Use without parameters
            >>> @task_decorator
            >>> async def my_task():
            >>>     return "result"
            >>>
            >>> # Use with service parameter
            >>> @task_decorator(service=True)
            >>> async def my_service():
            >>>     return "service_result"
            >>>
            >>> # Function with task_description default
            >>> @task_decorator
            >>> async def configured_task(task_description={'cpu': 4}):
            >>>     return "configured_result"

        Note:
            The decorator extracts and merges task_description parameters from both
            function definition defaults and runtime kwargs. Call-time parameters
            take precedence over definition-time defaults.
        """

        def outer(
            possible_func: Union[Callable, None] = None,
            service: bool = False,
            backend: Optional[str] = None,
            capture_stdio: bool = False,
        ):
            if not isinstance(service, bool):
                raise TypeError(
                    f"'service' must be a boolean, got {type(service).__name__}"
                )
            # The engine's backends are fixed when it is created
            if backend is not None and backend not in self._backends:
                raise ValueError(
                    f"Unknown backend {backend!r}: the engine's backends are "
                    + ", ".join(repr(name) for name in self._backends)
                )

            def actual_decorator(func: Callable) -> Callable:
                if not callable(func):
                    raise TypeError(
                        f"Expected a callable function, got {type(func).__name__}"
                    )

                # Extract definition-time task_description (if any)
                sig = inspect.signature(func)
                task_description_def = {}

                if "task_description" in sig.parameters:
                    param = sig.parameters["task_description"]
                    if param.default is not inspect.Parameter.empty:
                        if not isinstance(param.default, dict):
                            raise TypeError(
                                f"Default value for 'task_description' in function "
                                f"'{func.__name__}' must be a dict, got "
                                f"{type(param.default).__name__}"
                            )
                        task_description_def = param.default

                setattr(func, "__task_description__", task_description_def)
                is_async = inspect.iscoroutinefunction(func)

                @wraps(func)
                def wrapped(*args, **kwargs):
                    try:
                        if not is_async:
                            raise TypeError(
                                f"Function {func.__name__} must be async. "
                                "For sync functions, wrap them in async def."
                            )

                        # Extract task_description from call-time kwargs
                        task_description_call = kwargs.pop("task_description", {}) or {}

                        if not isinstance(task_description_call, dict):
                            raise TypeError(
                                f"Expected 'task_description' to be a dict, "
                                f"got {type(task_description_call)}"
                            )

                        # Merge call-time overrides over def-time defaults
                        task_description_final = {
                            **task_description_def,
                            **task_description_call,
                        }

                        return self._create_component(
                            func,
                            args,
                            kwargs,
                            is_service=service,
                            comp_type=comp_type,
                            task_type=task_type,
                            task_backend_specific_kwargs=task_description_final,
                            target_backend=backend,
                            capture_stdio=capture_stdio,
                        )

                    except Exception as e:
                        # Add context to any errors that occur
                        # during registration/execution
                        raise type(e)(
                            f"Error in decorated function '{func.__name__}': {str(e)}"
                        ) from e

                return wrapped

            # Handle both @decorator and @decorator(...)
            if callable(possible_func):
                return actual_decorator(possible_func)
            return actual_decorator

        return outer

    def _create_component(
        self,
        func: Callable,
        args: tuple,
        kwargs: dict,
        *,
        is_service: bool,
        comp_type: str,
        task_type: Optional[str],
        task_backend_specific_kwargs: Optional[dict] = None,
        target_backend: Optional[str] = None,
        capture_stdio: bool = False,
    ) -> asyncio.Future:
        """Creates a workflow component for one call of a decorated function.

        Returns the component's future at once; registration runs in an
        asyncio task (inside this call under an eager task factory, else
        later). For executable and prompt tasks it first awaits ``func``, and
        it waits for dependencies that are not yet registered.

        Args:
            func (Callable): The decorated async function
            args (tuple): Positional call arguments
            kwargs (dict): Keyword call arguments (``workflow_id`` is consumed)
            is_service (bool): Whether the component is a service
            comp_type (str): Component type (e.g., "task", "block")
            task_type (str): Task type, determines result handling
            task_backend_specific_kwargs (dict, optional): Backend-specific kwargs.
            target_backend (str, optional): Name of the backend to run on.
            capture_stdio (bool): If True, redirect stdout/stderr to files in the
            backend's _work_dir. task["stdout"] and task["stderr"] will be file paths
            instead of decoded strings. Only applies to executable tasks.

        Returns:
            asyncio.Future: The future tracking the component's execution.
        """
        has_futures = self._reject_foreign_futures(func, args, kwargs)

        comp_fut = _ComponentFuture()
        comp_fut.state = "PENDING"
        # Marks the future as a dependency for this engine only, also before
        # it registers (see `_reject_foreign_futures`).
        comp_fut._engine = self

        # Extract call-time workflow_id before storing kwargs or calling the function
        explicit_workflow_id = kwargs.pop("workflow_id", None)

        comp_desc = {
            "args": args,
            "function": func,
            "kwargs": kwargs,
            "is_service": is_service,
            "task_backend_specific_kwargs": task_backend_specific_kwargs or {},
            "target_backend": target_backend,
            "capture_stdio": capture_stdio,
            "_explicit_workflow_id": explicit_workflow_id,
        }

        async def register():
            try:
                if task_type == EXECUTABLE:
                    cmd = await func(*args, **kwargs)
                    if not cmd or not isinstance(cmd, str):
                        raise ValueError(
                            f"Executable task '{func.__name__}' must return "
                            "a non-empty command string"
                        )
                    parts = shlex.split(cmd)
                    if not parts:
                        raise ValueError(
                            f"Executable task '{func.__name__}' must return "
                            "a non-empty command string"
                        )
                    comp_desc[EXECUTABLE] = parts[0]
                    comp_desc["arguments"] = parts[1:]
                elif task_type == PROMPT:
                    comp_desc[PROMPT] = await func(*args, **kwargs)
                else:
                    comp_desc[EXECUTABLE] = None
                # Awaits only for futures of unregistered components, so the
                # common case adds no coroutine to registration. A call with
                # no future of this engine has none, so skip the scan.
                unregistered = (
                    self._unregistered_dependencies(args, kwargs)
                    if has_futures
                    else None
                )
                if unregistered:
                    unregistered = await self._wait_for_registration(unregistered)
                    if unregistered:
                        self._fail_unregistered_dependent(
                            comp_fut, func.__name__, unregistered
                        )
                        return
                # A future cancelled before it registers does not register,
                # even if its body caught the cancellation of this task.
                if comp_fut.done():
                    return
                # A body that outlives shutdown, or a call made after it,
                # does not register into the shut-down engine.
                if self._shutdown_event.is_set():
                    self.handle_component_cancellation({"uid": comp_fut.uid}, comp_fut)
                    return
                self._register_component(comp_fut, comp_type, comp_desc, task_type)
                # Dependents now recognise comp_fut by its task/block
                # attribute; let the finished task be freed. Assign, not
                # del: under an eager task factory this runs inside
                # create_task, before the caller could set the attribute.
                comp_fut._registration = None
            except Exception as e:
                if not comp_fut.done():
                    comp_fut.set_exception(e)
                    comp_fut.state = "FAILED"
            finally:
                self._pending_registrations.discard(comp_fut)

        # Assign the uid here so callers can read it before registration runs
        comp_desc["uid"] = self._assign_uid(prefix=comp_type)
        comp_fut.id = comp_desc["uid"].split(f"{comp_type}.")[1]
        comp_fut.uid = comp_desc["uid"]
        # Tracked until registration finishes, so shutdown can cancel it.
        # Added before create_task: with an eager task factory the
        # registration can finish, and discard comp_fut, inside it.
        self._pending_registrations.add(comp_fut)
        # Dependents called with this future before it registers wait for
        # this task. It is named after func, the name they report if
        # registration fails, and dropped once registration succeeds.
        registration = asyncio.create_task(register(), name=func.__name__)
        # An eager task factory can register the component inside
        # create_task: then keep the None that register set.
        if not hasattr(comp_fut, comp_type):
            comp_fut._registration = registration

        return comp_fut

    def _register_component(
        self,
        comp_fut: asyncio.Future,
        comp_type: str,
        comp_desc: dict,
        task_type: Optional[str] = None,
    ):
        """Registers a workflow component with shared registration logic.

        Handles the core registration process for both tasks and blocks.
        Sets up metadata, detects dependencies, and manages component storage.
        The caller assigns the uid and sets it on the future beforehand.

        Args:
            comp_fut (asyncio.Future): Future object for tracking component execution
            comp_type (str): Type of component ('task' or 'block')
            comp_desc (dict): Component description containing:
                - uid: The component uid, assigned by the caller
                - function: The callable to execute
                - args: Function arguments
                - kwargs: Function keyword arguments
                - task_backend_specific_kwargs: Backend-specific parameters
            task_type (str, optional): Specific task type for execution handling.
                                       Defaults to None.

        Returns:
            asyncio.Future: The future object with:
                - Assigned component ID
                - Associated component description
                - Registration in workflow tracking structures

        Raises:
            ValueError: If an executable task returns non-string output

        Side Effects:
            - Updates self.components with new component
            - Updates self.dependencies with component dependencies
            - Logs component registration
            - Undoes all of these if it fails (see `_unregister_component`)
        """

        # make sure not to specify both func and executable at the same time
        comp_desc["name"] = comp_desc["function"].__name__
        # call-time workflow_id takes precedence over the ContextVar
        comp_desc["workflow_id"] = (
            comp_desc.pop("_explicit_workflow_id", None) or self._workflow_id_ctx.get()
        )

        if task_type == EXECUTABLE:
            comp_desc[FUNCTION] = None  # Clear function since we're using executable
        elif task_type == PROMPT:
            # For prompt tasks, validate the prompt value
            prompt_value = comp_desc.get(PROMPT)
            if not prompt_value or not isinstance(prompt_value, str):
                raise ValueError(
                    f"Prompt task '{comp_desc['name']}' must return a non-empty string prompt"
                )
            comp_desc[FUNCTION] = None
            comp_desc[EXECUTABLE] = None
        else:
            # For regular tasks, clear executable/prompt and keep function
            comp_desc[EXECUTABLE] = None
            comp_desc[PROMPT] = None

        # Precompute static telemetry fields once — reused by all downstream emit calls
        comp_desc["_tel_task_type"] = task_type or FUNCTION
        comp_desc["_tel_executable"] = comp_desc.get(EXECUTABLE) or comp_desc.get(
            "name", ""
        )

        # Detect dependencies (futures may be passed positionally or as kwargs)
        comp_deps, input_files_deps, output_files_deps = self._detect_dependencies(
            comp_desc["args"], comp_desc["kwargs"]
        )

        comp_desc["metadata"] = {
            "dependencies": comp_deps,
            "input_files": input_files_deps,
            "output_files": output_files_deps,
        }

        # A failure from here on undoes everything stored so far. A future left
        # with its task/block attribute looks registered, and its dependents
        # would wait for a component that never runs.
        try:
            # Setup future (_create_component already set comp_fut.id and .uid)
            setattr(comp_fut, comp_type, comp_desc)

            # Store component that will be sent to the backend
            self.components[comp_desc["uid"]] = {
                "type": comp_type,
                "future": comp_fut,
                "description": comp_desc,
            }

            self.dependencies[comp_desc["uid"]] = comp_deps

            logger.debug(
                "Registered %s: '%s' with id of %s",
                comp_type,
                comp_desc["name"],
                comp_desc["uid"],
            )

            if self._policy is not None:
                self._stamp_order(comp_desc, comp_deps)

            # Update dependency tracking; wake the run loop only if it is ready
            if self._update_dependency_tracking(comp_desc["uid"]):
                self._kick()

            # Block and service futures can resolve outside the completion handlers
            # (a user cancels a block; a service_callback sets the result): report
            # them via a done callback.  Plain tasks are reported by the handlers.
            if comp_type == BLOCK or comp_desc.get("is_service"):
                comp_fut.add_done_callback(
                    lambda _, u=comp_desc["uid"]: self._on_done(u)
                )

            # Track block membership: if this component is registered from within a
            # block's execution context, record it so it gets cancelled when the block
            # is cancelled. Read ContextVar directly — not comp_desc["workflow_id"]
            # which may be overridden by an explicit call-time kwarg (a telemetry
            # label, not a membership signal).
            parent_block_uid = self._workflow_id_ctx.get()
            if (
                parent_block_uid
                and parent_block_uid in self.components
                and self.components[parent_block_uid]["type"] == BLOCK
            ):
                self._block_members.setdefault(parent_block_uid, set()).add(
                    comp_desc["uid"]
                )
                comp_fut.add_done_callback(
                    lambda _, b_uid=parent_block_uid, tuid=comp_desc["uid"]: (
                        self._remove_member(b_uid, tuid)
                    )
                )

            if self._telemetry is not None:
                self._emit(
                    "TaskCreated",
                    task_id=comp_desc["uid"],
                    workflow_id=comp_desc.get("workflow_id"),
                    attributes={
                        "executable": comp_desc["_tel_executable"],
                        "task_type": comp_desc["_tel_task_type"],
                        "depends_on": [d["uid"] for d in comp_deps],
                    },
                )

            # Emit TaskResolved immediately for tasks with no dependencies.
            # Tasks with deps will emit from _notify_dependents when the count hits 0.
            if (
                self._telemetry is not None
                and comp_type == TASK
                and self._dependency_count.get(comp_desc["uid"], -1) == 0
            ):
                self._emit(
                    "asyncflow.TaskResolved",
                    task_id=comp_desc["uid"],
                    workflow_id=comp_desc.get("workflow_id"),
                    attributes={
                        "executable": comp_desc["_tel_executable"],
                        "task_type": comp_desc["_tel_task_type"],
                    },
                )
        except BaseException:
            self._unregister_component(comp_fut, comp_type, comp_desc["uid"])
            raise

        return comp_fut

    def _stamp_order(self, comp_desc: dict, comp_deps: list) -> None:
        """Records what a policy orders and routes tasks by.

        ``_seq`` counts registrations. ``_lineage`` is the ``_seq`` of the oldest
        ancestor: a dependency or the enclosing block, transitively. ``_scope`` is the
        ``workflow_id`` the outermost enclosing component was called with, so a
        block's members share the scope the block was called in. ``_backend`` is the
        name of the backend the task runs on.
        """
        seq = lineage = next(_SEQUENCE)
        for dep in comp_deps:  # the descriptions of the dependencies
            lineage = min(lineage, dep.get("_lineage", seq))
        scope = comp_desc["workflow_id"]
        parent = self.components.get(self._workflow_id_ctx.get() or "")
        if parent is not None and parent["type"] == BLOCK:
            lineage = min(lineage, parent["description"].get("_lineage", seq))
            scope = parent["description"].get("_scope")
        comp_desc["_seq"] = seq
        comp_desc["_lineage"] = lineage
        comp_desc["_scope"] = scope
        comp_desc["_backend"] = (
            comp_desc["target_backend"] or self._default_backend_name
        )

    def _unregister_component(
        self, comp_fut: asyncio.Future, comp_type: str, uid: str
    ) -> None:
        """Undoes what `_register_component` stored before it failed.

        The future is left as that of any component that failed to register: with
        its exception set by the caller and no task or block attribute, so its
        dependents fail with DependencyFailureError (see
        `_unregistered_dependencies`). Telemetry events already emitted stay.

        Args:
            comp_fut (asyncio.Future): Future of the component.
            comp_type (str): Type of component ('task' or 'block').
            uid (str): The component uid.
        """
        if hasattr(comp_fut, comp_type):
            delattr(comp_fut, comp_type)
        self.components.pop(uid, None)
        self.dependencies.pop(uid, None)
        self._dependency_count.pop(uid, None)
        for dependents in self._dependents_map.values():
            dependents.discard(uid)
        if uid in self._ready_queue:
            self._ready_queue.remove(uid)
        parent_block_uid = self._workflow_id_ctx.get()
        if parent_block_uid:
            self._remove_member(parent_block_uid, uid)

    def _assign_uid(self, prefix: str) -> str:
        """Generates a unique identifier (UID) for a flow component using a counter.

        Args:
            prefix (str): The prefix to use for the UID.

        Returns:
            str: A unique identifier like 'task.000001'.
        """
        uid = get_next_uid()
        return f"{prefix}.{uid}"

    def _reject_foreign_futures(self, func: Callable, args, kwargs) -> bool:
        """Raises TypeError for an asyncio future in args or kwargs that is not the
        future of a task or block of this engine.

        Only those are dependencies (see `_detect_dependencies`): a plain Future or
        Task has no component to wait for, and the component of another engine's
        future is never resolved by this engine. `_create_component` sets `_engine`
        on the future of a task or block when it is created, before it registers.

        Args:
            func (Callable): The decorated function, to name a positional argument.
            args (tuple): Positional arguments of the call.
            kwargs (dict): Keyword arguments of the call.

        Returns:
            bool: Whether an argument is the future of a task or block of this
                engine, so that registration scans the arguments again only then.

        Raises:
            TypeError: If an argument is a plain asyncio Future or Task, or the
                future of a task or block of another engine.
        """
        # Runs on every call: two plain loops, the message only on a rejection.
        has_futures = False
        for key, arg in enumerate(args):
            if isinstance(arg, asyncio.Future):
                if getattr(arg, "_engine", None) is not self:
                    raise self._foreign_future_error(func, key, arg)
                has_futures = True
        for key, arg in kwargs.items():
            if isinstance(arg, asyncio.Future):
                if getattr(arg, "_engine", None) is not self:
                    raise self._foreign_future_error(func, key, arg)
                has_futures = True
        return has_futures

    @staticmethod
    def _foreign_future_error(func: Callable, key, arg: asyncio.Future) -> TypeError:
        """Builds the TypeError that `_reject_foreign_futures` raises.

        Args:
            func (Callable): The decorated function, to name a positional argument.
            key (Union[int, str]): Position or keyword of the argument.
            arg (asyncio.Future): The rejected future.

        Returns:
            TypeError: Names the argument, says what it is and what to pass instead.
        """
        if isinstance(key, int):
            # Name a positional argument after its parameter, if it has one.
            params = [
                p.name
                for p in inspect.signature(func).parameters.values()
                if p.kind in (p.POSITIONAL_ONLY, p.POSITIONAL_OR_KEYWORD)
            ]
            name = (
                f"argument '{params[key]}'"
                if key < len(params)
                else f"positional argument {key + 1}"
            )
        else:
            name = f"argument '{key}'"
        if getattr(arg, "_engine", None) is None:
            kind = "Task" if isinstance(arg, asyncio.Task) else "Future"
            problem = (
                f"is a plain asyncio {kind}, not the future of a task or block; "
                "only those are dependencies"
            )
        else:
            problem = (
                f"is the future of {arg.uid} of another WorkflowEngine; only the "
                "futures of this engine's tasks and blocks are dependencies"
            )
        return TypeError(
            f"{name} {problem}. Await it and pass its result, or await it in a "
            "block and pass the block's future."
        )

    def _unregistered_dependencies(self, args, kwargs) -> list:
        """Returns the futures in args and kwargs whose component has not registered.

        Executable and prompt tasks register only after their body returns, so a
        dependent can be called with the future of a component that has not
        registered yet. `_detect_dependencies` recognises a dependency by the `task`
        or `block` attribute set at registration, so the dependent must register
        after its dependencies (see `_wait_for_registration`).

        Args:
            args (tuple): Positional arguments of the dependent.
            kwargs (dict): Keyword arguments of the dependent.

        Returns:
            list: Futures of components whose registration is pending or failed,
                usually empty.
        """
        return [
            arg
            for arg in (*args, *kwargs.values())
            if isinstance(arg, asyncio.Future)
            and not hasattr(arg, TASK)
            and not hasattr(arg, BLOCK)
            and hasattr(arg, "_registration")
        ]

    async def _wait_for_registration(self, futures: list) -> list:
        """Waits until the registration of every component in futures has finished.

        It waits for all of them, as `run` waits for all the dependencies of a
        dependent before it fails or cancels it, so the outcome does not depend on
        which registration finishes first.

        Args:
            futures (list): Futures from `_unregistered_dependencies`.

        Returns:
            list: Futures whose component did not register, because its
                registration failed or was cancelled.
        """
        pending = [fut._registration for fut in futures if not fut._registration.done()]
        if pending:
            # Unlike awaiting the tasks, asyncio.wait does not cancel them
            # when this registration is cancelled.
            await asyncio.wait(pending)
        return [
            fut for fut in futures if not hasattr(fut, TASK) and not hasattr(fut, BLOCK)
        ]

    def _fail_unregistered_dependent(
        self, comp_fut: asyncio.Future, name: str, unregistered: list
    ) -> None:
        """Cancels or fails a dependent of components that did not register, as `run`
        does for a dependent of cancelled or failed components, through
        `handle_component_cancellation` and `handle_component_failure`.

        Args:
            comp_fut (asyncio.Future): Future of the dependent, not registered.
            name (str): Name of the dependent.
            unregistered (list): Futures of the dependencies that did not register.
        """
        if comp_fut.done():
            return

        component = {"uid": comp_fut.uid}
        # A dependency future that is not done had its registration cancelled.
        if any(fut.cancelled() or not fut.done() for fut in unregistered):
            self.handle_component_cancellation(component, comp_fut)
            return

        self.handle_component_failure(
            component,
            comp_fut,
            DependencyFailureError(
                message=f"Cannot execute '{name}' due to dependency failure",
                failed_dependencies=[
                    fut._registration.get_name() for fut in unregistered
                ],
                root_cause=unregistered[0].exception(),
            ),
        )

    def _detect_dependencies(
        self, possible_args_dependencies, possible_kw_dependencies=None
    ):
        """Detects and categorizes possible dependencies into blocks/tasks, input files,
        and output files.

        This method iterates over positional and keyword arguments and classifies
        them into three categories:
        - Blocks/Tasks that are instances of `Future` with a `task` or `block`
          attribute (task dependencies).
        - Input files that are instances of `InputFile`
          (files required by the task only).
        - Output files that are instances of `OutputFile`
          (files produced by the task only).

        Args:
            possible_args_dependencies (list): Positional arguments that may be
            dependencies: blocks, tasks, input files, and output files.
            possible_kw_dependencies (dict, optional): Keyword arguments whose
            values are scanned the same way as `possible_args_dependencies`.

        Returns:
            tuple: A tuple containing three lists:
                - `dependencies`: A list of flow components that need to be completed,
                   each listed once even if passed multiple times.
                - `input_files`: A list of input file names that need to be fetched.
                - `output_files`: A list of output file names that need to be retrieved
                   from the task folder.
        """
        dependencies = []
        input_files = []
        output_files = []
        seen_dep_uids = set()

        all_possible_deps = list(possible_args_dependencies)

        if possible_kw_dependencies:
            all_possible_deps.extend(possible_kw_dependencies.values())

        for possible_dep in all_possible_deps:
            # Flow component dependency
            if isinstance(possible_dep, asyncio.Future):
                if hasattr(possible_dep, TASK):
                    possible_dep = possible_dep.task
                elif hasattr(possible_dep, BLOCK):
                    possible_dep = possible_dep.block
                # A component passed more than once is a single dependency:
                # counting it twice would keep the dependent's unresolved
                # count above zero forever, since it is notified only once.
                if isinstance(possible_dep, dict):
                    if possible_dep["uid"] in seen_dep_uids:
                        continue
                    seen_dep_uids.add(possible_dep["uid"])
                dependencies.append(possible_dep)
            # Input file dependency
            elif isinstance(possible_dep, InputFile):
                input_files.append(possible_dep.filename)
            # Output file dependency
            elif isinstance(possible_dep, OutputFile):
                output_files.append(possible_dep.filename)

        return dependencies, input_files, output_files

    async def _extract_dependency_values(self, comp_desc: dict):
        """Resolve Future objects in args and kwargs to their actual values. This is
        called right before submission when all dependencies are guaranteed to be done.

        Args:
            comp_desc: Component description dict

        Returns:
            tuple: (resolved_args, resolved_kwargs)
        """
        resolved_args = []
        resolved_kwargs = {}

        # Resolve args
        for arg in comp_desc["args"]:
            if isinstance(arg, asyncio.Future):
                resolved_args.append(arg.result())  # Safe call, non-blocking
            else:
                resolved_args.append(arg)

        # Resolve kwargs
        for key, value in comp_desc["kwargs"].items():
            if isinstance(value, asyncio.Future):
                resolved_kwargs[key] = (
                    value.result()
                )  # Safe call are done, non-blocking
            else:
                resolved_kwargs[key] = value

        return tuple(resolved_args), resolved_kwargs

    def _clear_internal_records(self):
        """Clear workflow components and their dependencies."""
        self.components.clear()
        self.dependencies.clear()
        self._ready_queue.clear()
        self._dependents_map.clear()
        self._dependency_count.clear()
        self._block_members.clear()
        self._block_asyncio_tasks.clear()
        self._pending_cancels.clear()
        self.resolved.clear()
        self.running.clear()
        self._task_submit_times.clear()
        self._task_start_times.clear()
        self._held.clear()
        self._dispatched.clear()

    def _kick(self) -> None:
        """Wake the run loop if it is idle; a no-op while it is busy."""
        wakeup = self._wakeup
        if wakeup is not None and not wakeup.done():
            wakeup.set_result(None)

    def _on_done(self, comp_uid: str) -> None:
        """Release the dependents of a resolved component right away.

        Called by the completion handlers, the local cancel path, and the done callbacks
        of blocks and services.  Idempotent: dependents are released on the first call
        only.  A task the policy still holds leaves it; a dispatched task keeps its
        slot until the backend reports it (see `task_callbacks`).
        """
        self.running.discard(comp_uid)
        kick = self._notify_dependents(comp_uid)
        if self._held and comp_uid in self._held:
            # Resolved while the policy held it (cancelled): it never runs
            self._held.discard(comp_uid)
            kick = self._release(comp_uid, None) or kick
        if kick:
            self._kick()

    def _release(self, uid: str, state: Optional[str], observed=None) -> bool:
        """Gives a task back to the policy; returns True if it can dispatch now.

        A policy that raises is logged and goes on: a backend callback, a cancel
        or shutdown would otherwise stop half-way.
        """
        self._changed = True
        try:
            self._policy.release(uid, state, observed)
            return self._policy.runnable()
        except Exception:
            logger.exception("Policy %r failed to release %s", self._policy, uid)
            return False

    def _runnable(self) -> bool:
        """The policy's ``runnable()``; a policy that raises is logged, as idle."""
        try:
            return self._policy.runnable()
        except Exception:
            logger.exception("Policy %r failed to say if it is runnable", self._policy)
            return False

    def _notify_dependents(self, comp_uid: str) -> bool:
        """Notify dependents that a component has completed and update ready queue.

        Returns:
            bool: True if any dependent became ready.
        """
        became_ready = False
        for dependent_uid in self._dependents_map.pop(comp_uid, ()):
            if dependent_uid in self._dependency_count:
                self._dependency_count[dependent_uid] -= 1
                if self._dependency_count[dependent_uid] == 0:
                    self._ready_queue.append(dependent_uid)
                    became_ready = True
                    dep_comp = self.components.get(dependent_uid)
                    if (
                        self._telemetry is not None
                        and dep_comp
                        and dep_comp["type"] == TASK
                    ):
                        dep_desc = dep_comp["description"]
                        self._emit(
                            "asyncflow.TaskResolved",
                            task_id=dependent_uid,
                            workflow_id=dep_desc.get("workflow_id"),
                            attributes={
                                "executable": dep_desc["_tel_executable"],
                                "task_type": dep_desc["_tel_task_type"],
                            },
                        )

        # Clean up
        self._dependency_count.pop(comp_uid, None)
        return became_ready

    def _remove_member(self, block_uid: str, task_uid: str) -> None:
        """Remove a completed task from its parent block's member set."""
        members = self._block_members.get(block_uid)
        if members is not None:
            members.discard(task_uid)
            if not members:
                del self._block_members[block_uid]

    def _create_dependency_failure_exception(self, comp_desc: dict, failed_deps: list):
        """Create a DependencyFailureError exception that shows both the immediate
        failure and the root cause from failed dependencies.

        Args:
            comp_desc (dict): Description of the component that cannot execute
            failed_deps (list): List of exceptions from failed dependencies

        Returns:
            DependencyFailureError: Exception with detailed failure information
        """
        # Get the first failed dependency's exception as root cause
        root_exception = failed_deps[0]
        # Create a descriptive error message
        error_message = (
            f"Cannot execute '{comp_desc['name']}' due to dependency failure"
        )

        # Get names of failed dependencies
        failed_dep_names = []
        dependencies = self.dependencies[comp_desc["uid"]]
        dep_futures = [self.components[dep["uid"]]["future"] for dep in dependencies]

        for dep, dep_future in zip(dependencies, dep_futures):
            if dep_future.exception() is not None:
                failed_dep_names.append(dep["name"])

        return DependencyFailureError(
            message=error_message,
            failed_dependencies=failed_dep_names,
            root_cause=root_exception,
        )

    def _get_dependency_output_files(self, dependencies):
        """Helper method to get all output files from dependencies.

        Args:
            dependencies: List of dependency descriptions

        Returns:
            set: Set of output file names from all dependencies
        """
        dependency_output_files = set()
        for dep in dependencies:
            dep_desc = self.components[dep["uid"]]["description"]
            for output_file in dep_desc["metadata"]["output_files"]:
                dependency_output_files.add(Path(output_file).name)
        return dependency_output_files

    async def run(self):
        """Manages asynchronous execution of workflow components.

        Continuously monitors and manages workflow components, handling their
        dependencies and execution states. Performs dependency resolution and
        prepares components for execution when their dependencies are satisfied.

        Workflow Process:
            1. Monitors unresolved components
            2. Checks dependency resolution status
            3. Prepares resolved components for execution
            4. Handles data staging between components
            5. Submits ready components to execution

        Raises:
            asyncio.CancelledError: If the coroutine is cancelled during execution

        State Management:
            - unresolved (set): Component UIDs with pending dependencies
            - resolved (set): Component UIDs with satisfied dependencies
            - running (list): Currently executing component UIDs
            - dependencies (dict): Maps component UIDs to dependency info
            - components (dict): Maps UIDs to component descriptions and futures
            - queue (asyncio.Queue): Execution queue for ready components

        Note:
            - Runs indefinitely until cancelled or shutdown is signaled
            - Completion handlers release dependents directly (``_on_done``)
              and wake the loop only when a component became ready
            - When the ready queue is empty the loop sleeps on a single
              future: no timeout, no polling
            - Handles both implicit and explicit data dependencies
            - Trigger internal shutdown on loop failure
        """
        while not self._shutdown_event.is_set():
            try:
                to_submit = []

                # Process ready components
                while self._ready_queue and not self._shutdown_event.is_set():
                    comp_uid = self._ready_queue.popleft()

                    # Skip if already processed
                    if comp_uid in self.resolved or comp_uid in self.running:
                        continue

                    # Check if future is already done (could be cancelled/failed)
                    if self.components[comp_uid]["future"].done():
                        self.resolved.add(comp_uid)
                        self._notify_dependents(comp_uid)
                        continue

                    # Verify dependencies are still met
                    dependencies = self.dependencies[comp_uid]
                    dep_futures = [
                        self.components[dep["uid"]]["future"] for dep in dependencies
                    ]

                    failed_deps = []
                    cancelled_deps = []

                    for fut in dep_futures:
                        if fut.cancelled():
                            cancelled_deps.append(fut)
                        elif fut.exception() is not None:
                            failed_deps.append(fut.exception())

                    # Handle dependency issues
                    if cancelled_deps or failed_deps:
                        comp_desc = self.components[comp_uid]["description"]

                        if cancelled_deps:
                            logger.info(
                                f"Cancelling {comp_desc['name']} "
                                "due to cancelled dependencies"
                            )
                            self.handle_component_cancellation(
                                comp_desc, self.components[comp_uid]["future"]
                            )
                        else:  # failed_deps
                            chained_exception = (
                                self._create_dependency_failure_exception(
                                    comp_desc, failed_deps
                                )
                            )
                            self.handle_component_failure(
                                comp_desc,
                                self.components[comp_uid]["future"],
                                chained_exception,
                            )

                        # Common cleanup (the handlers released the dependents)
                        self.resolved.add(comp_uid)
                        continue

                    # Handle data dependencies for tasks
                    comp_desc = self.components[comp_uid]["description"]
                    if self.components[comp_uid]["type"] == TASK:
                        # Data linking runs only on backends that declare it;
                        # implicit and explicit linking are independent.
                        if self._links_implicit_data and self.implicit_data_mode:
                            for dep in dependencies:
                                dep_desc = self.components[dep["uid"]]["description"]

                                # Link implicit data dependencies
                                if not dep_desc["metadata"].get("output_files"):
                                    logger.debug(
                                        "Linking implicit file(s): from %s to %s",
                                        dep_desc["name"],
                                        comp_desc["name"],
                                    )
                                    self.backend.link_implicit_data_deps(
                                        dep_desc, comp_desc
                                    )

                        if self._links_explicit_data:
                            explicit_files_to_stage = []

                            for dep in dependencies:
                                dep_desc = self.components[dep["uid"]]["description"]

                                # Link explicit data dependencies
                                for output_file in dep_desc["metadata"]["output_files"]:
                                    if (
                                        output_file
                                        in comp_desc["metadata"]["input_files"]
                                    ):
                                        logger.debug(
                                            "Linking explicit file (%s) from %s to %s",
                                            output_file,
                                            dep_desc["name"],
                                            comp_desc["name"],
                                        )
                                        data_dep = self.backend.link_explicit_data_deps(
                                            src_task=dep_desc,
                                            dst_task=comp_desc,
                                            file_name=output_file,
                                        )
                                        explicit_files_to_stage.append(data_dep)

                            # Input staging data dependencies
                            dependency_output_files = self._get_dependency_output_files(
                                dependencies
                            )
                            staged_targets = {
                                Path(item["target"]).name
                                for item in explicit_files_to_stage
                            }

                            for input_file in comp_desc["metadata"]["input_files"]:
                                input_basename = Path(input_file).name
                                if (
                                    input_basename not in staged_targets
                                    and input_basename not in dependency_output_files
                                ):
                                    logger.debug(
                                        "Staging %s to %s work dir",
                                        input_file,
                                        comp_desc["name"],
                                    )
                                    data_dep = self.backend.link_explicit_data_deps(
                                        src_task=None,
                                        dst_task=comp_desc,
                                        file_name=input_basename,
                                        file_path=input_file,
                                    )
                                    explicit_files_to_stage.append(data_dep)

                    try:
                        # Update the component description with resolved values
                        (
                            comp_desc["args"],
                            comp_desc["kwargs"],
                        ) = await self._extract_dependency_values(comp_desc)
                    except Exception as e:
                        logger.error(
                            f"Failed to resolve future for {comp_desc['name']}: {e}"
                        )
                        self.handle_component_failure(
                            comp_desc, self.components[comp_uid]["future"], e
                        )
                        self.resolved.add(comp_uid)
                        continue
                    except asyncio.CancelledError:
                        # Only a cancelled future can raise this here:
                        # _extract_dependency_values never suspends, so the run
                        # task itself cannot be cancelled inside it. Cancel the
                        # dependent instead of letting it stop the run loop.
                        logger.info(f"Cancelling {comp_desc['name']}")
                        self.handle_component_cancellation(
                            comp_desc, self.components[comp_uid]["future"]
                        )
                        self.resolved.add(comp_uid)
                        continue

                    if (
                        self._policy is not None
                        and self.components[comp_uid]["type"] == TASK
                        and not comp_desc["is_service"]
                    ):
                        # Plain tasks wait in the policy; blocks run in the
                        # engine and services are long-lived, so both bypass it
                        try:
                            self._policy.enqueue(comp_uid, comp_desc)
                        except Exception as e:  # the policy rejects the task
                            self.handle_component_failure(
                                comp_desc, self.components[comp_uid]["future"], e
                            )
                            self.resolved.add(comp_uid)
                            continue
                        self._held.add(comp_uid)
                    else:
                        to_submit.append(comp_desc)
                        # Now, not after submit: it tells cancel() that submit
                        # has this task, which is not in running until submit
                        # returns. A task the policy holds is not resolved yet.
                        self.resolved.add(comp_uid)
                    if logger.isEnabledFor(logging.DEBUG):
                        logger.debug(
                            "Ready to submit: %s with resolved dependencies: %s",
                            comp_desc["name"],
                            [dep["name"] for dep in dependencies],
                        )

                    if (
                        self._telemetry is not None
                        and self.components[comp_uid]["type"] == TASK
                    ):
                        self._emit(
                            "TaskQueued",
                            task_id=comp_uid,
                            workflow_id=comp_desc.get("workflow_id"),
                            attributes={
                                "executable": comp_desc["_tel_executable"],
                                "task_type": comp_desc["_tel_task_type"],
                            },
                        )

                if self._policy is not None and not self._shutdown_event.is_set():
                    self._dispatch(to_submit)

                # Submit ready components
                if to_submit:
                    if self._policy is not None:
                        self._submitting = frozenset(d["uid"] for d in to_submit)
                    await self.submit(to_submit)
                    self._submitting = frozenset()
                    for comp_desc in to_submit:
                        comp_uid = comp_desc["uid"]
                        # Done already: the backend completed the task inside
                        # submit_tasks (its handler released the dependents), or
                        # user code resolved or cancelled the future meanwhile.
                        # _on_done is idempotent, so release in both cases.
                        if self.components[comp_uid]["future"].done():
                            self._on_done(comp_uid)
                        else:
                            self.running.add(comp_uid)
                    # Every backend knows these tasks now
                    while self._pending_cancels:
                        self._pending_cancels.pop()._cancel_on_backend()

                # Dispatch again only if the policy changed since dispatch(): a
                # policy that says it can start a task but dispatches none does not
                # keep the loop spinning
                if self._ready_queue or (self._changed and self._runnable()):
                    # More work queued: yield to other coroutines, then continue.
                    await asyncio.sleep(0)
                else:
                    # Idle: sleep until _kick() (a component became ready) or
                    # shutdown.  No timeout and nothing to poll.
                    self._wakeup = self.loop.create_future()
                    try:
                        await self._wakeup
                    finally:
                        self._wakeup = None

            except asyncio.CancelledError:
                logger.debug("Run component stopped")
                break
            except Exception as e:
                logger.exception(f"Error in run loop: {e}")
                await self._handle_shutdown_signal(signal.SIGUSR1, source="internal")
                break

    def _dispatch(self, to_submit: list) -> None:
        """Appends the tasks the policy dispatches now to ``to_submit``."""
        changed = False  # a task of this engine was dispatched, or left the policy
        for comp_desc in self._policy.dispatch():
            uid = comp_desc["uid"]
            if uid not in self._held:
                if uid in self._dispatched:  # in flight already: a policy bug
                    logger.warning("Policy %r dispatched %s again", self._policy, uid)
                else:  # not this engine's, or dropped already
                    self._release(uid, None)
                continue
            self._held.discard(uid)
            changed = True
            if self.components[uid]["future"].done():
                # Resolved outside the engine while held: it never runs, and its
                # dependents go on as they would without a policy
                self._release(uid, None)
                self._on_done(uid)
                continue
            self._dispatched.add(uid)
            self.resolved.add(uid)  # submit has it now, see the run loop
            to_submit.append(comp_desc)
        self._changed = changed  # the policy may have more to start

    async def submit(self, objects: list) -> None:
        """Manages asynchronous submission of tasks/blocks to the execution backend.

        Retrieves and submit ready tasks and blocks for execution. Separates incoming
        objects into tasks and blocks based on their UID pattern, and dispatches each
        to the appropriate backend method.

        Submission Process:
            1. Receive batch of objects
            2. Filters objects into tasks and blocks
            3. Submits tasks via `backend.submit_tasks`
            4. Submits blocks via `_submit_blocks` asynchronously

        Args:
            objects: Tasks and blocks are identified by `uid` field content

        Returns:
            None

        Raises:
            Exception: If an unexpected error occurs during submission
        """
        try:
            # Separate tasks and blocks
            tasks = [t for t in objects if t and BLOCK not in t["uid"]]
            blocks = [b for b in objects if b and TASK not in b["uid"]]

            if logger.isEnabledFor(logging.DEBUG):
                logger.debug(
                    "Submitting %d tasks/blocks for execution: %s",
                    len(objects),
                    [b["name"] for b in objects],
                )

            if tasks:
                if self._telemetry is not None:
                    now = time.time()
                    for t in tasks:
                        self._task_submit_times[t["uid"]] = now
                        self._emit(
                            "TaskSubmitted",
                            task_id=t["uid"],
                            workflow_id=t.get("workflow_id"),
                            event_time=now,
                            attributes={
                                "executable": t["_tel_executable"],
                                "task_type": t["_tel_task_type"],
                            },
                        )

                if not any(t.get("target_backend") for t in tasks):
                    # Fast path: all tasks go to the default backend
                    await self.backend.submit_tasks(tasks)
                else:
                    by_backend: dict = {}
                    for t in tasks:
                        by_backend.setdefault(
                            t.get("target_backend") or self._default_backend_name, []
                        ).append(t)
                    # Submit to all target backends in parallel
                    await asyncio.gather(
                        *(
                            self._backends[b_name].submit_tasks(b_tasks)
                            for b_name, b_tasks in by_backend.items()
                        )
                    )
            if blocks:
                await self._submit_blocks(blocks)
        except Exception as e:
            logger.exception(f"Error in submit component: {e}")
            raise

    async def _submit_blocks(self, blocks: list):
        """Submits workflow blocks for asynchronous execution.

        Iterates over a list of resolved workflow blocks and schedules each for
        execution as a coroutine. Each block's function is invoked with its
        specified arguments, and its future is updated to reflect the execution
        result.

        Submission Process:
            1. Iterates through provided blocks
            2. Extracts `function`, `args`, and `kwargs` for each block
            3. Retrieves the associated `future` for tracking execution result
            4. Schedules execution using `asyncio.create_task`

        Args:
            blocks (list): A list of block descriptors (dicts) containing
                - 'uid' (str): Unique identifier of the block
                - 'function' (Callable): The coroutine function to execute
                - 'args' (list): Positional arguments for the function
                - 'kwargs' (dict): Keyword arguments for the function

        State Management:
            - components (dict): Maps block UIDs to their metadata and future objects
            - Each block execution is tracked via its associated future

        Note:
            - Does not block; schedules all executions asynchronously
            - Relies on `execute_block` to handle the actual function call and future
        """
        for block in blocks:
            block_uid = block["uid"]
            block_fut = self.components[block_uid]["future"]
            # Before create_task: an eager task factory runs a block that does not
            # suspend to the end inside create_task.
            if not block_fut.done():
                block_fut.state = "RUNNING"
            t = asyncio.create_task(
                self.execute_block(
                    block_fut, block["function"], *block["args"], **block["kwargs"]
                ),
                name=block_uid,
            )
            self._block_asyncio_tasks[block_uid] = t
            # Remove from registry when the asyncio.Task finishes (any outcome)
            t.add_done_callback(
                lambda _, uid=block_uid: self._block_asyncio_tasks.pop(uid, None)
            )

            # Wire cancellation: if block_fut is cancelled externally after submission,
            # propagate to the asyncio.Task.
            def _on_block_fut_done(f, task=t, b_uid=block_uid):
                members = self._block_members.pop(b_uid, None)
                if f.cancelled():
                    task.cancel()
                    f.state = "CANCELLED"
                    if members:
                        for member_uid in members:
                            comp = self.components.get(member_uid)
                            if comp and not comp["future"].done():
                                comp["future"].cancel()

            block_fut.add_done_callback(_on_block_fut_done)

    async def execute_block(
        self, block_fut: asyncio.Future, func: Callable, *args: Any, **kwargs: Any
    ) -> None:
        """Executes a block function and sets its result on the associated future.

        Calls the given function with provided args, awaiting it if it's a coroutine,
        or running it in the executor otherwise. On completion, updates the `block_fut`
        with the result or exception. Does not call the function if `block_fut` is
        already done.

        Args:
            block_fut (asyncio.Future): Future to store the result or exception.
            func (Callable): Function or coroutine function to execute.
            *args: Positional arguments to pass to the function.
            **kwargs: Keyword arguments to pass to the function.

        Returns:
            None
        """

        # Done before this first step: cancelled while submit was suspended on the
        # tasks of the batch, or after create_task. The done callback that cancels
        # this task runs too late to stop the body from starting.
        if block_fut.done():
            return

        block_uid = block_fut.block["uid"]
        token = self._workflow_id_ctx.set(block_uid)
        try:
            scope = (
                self._telemetry.span_scope(
                    "block", {"asyncflow.workflow_id": block_uid}
                )
                if self._telemetry is not None
                else nullcontext()
            )
            with scope:
                result = await func(*args, **kwargs)
            if not block_fut.done():
                self.handle_component_success(
                    {"uid": block_uid, "return_value": result}, block_fut
                )
        except Exception as e:
            if not block_fut.done():
                self.handle_component_failure(block_fut.block, block_fut, e)
        except asyncio.CancelledError:
            # The block body raised CancelledError, e.g. by awaiting a member task
            # that was cancelled. Cancel the block so it and its dependents don't
            # hang. When the engine itself cancelled the block (block_fut.cancel()
            # or shutdown), block_fut is already done and this is a no-op.
            self.handle_component_cancellation(block_fut.block, block_fut)
            raise
        finally:
            self._workflow_id_ctx.reset(token)

    def handle_component_success(
        self, component: dict, component_fut: asyncio.Future
    ) -> None:
        """Handles successful completion of a component (task or block).

        Sets the result of the component's future: the function's return value for
        function tasks and blocks, or stdout for executable and prompt tasks. If the
        future is already resolved (e.g. outside the engine), logs a warning and
        releases the component's dependents.

        Args:
            component (dict): Completed component descriptor containing
                - 'uid' (str): Unique component identifier
                - 'return_value' / 'stdout': Result of the execution
            component_fut (asyncio.Future): Future to set the result on.
        """
        internal_component = self.components[component["uid"]]["description"]

        if not component_fut.done():
            if internal_component[FUNCTION]:
                component_fut.set_result(component["return_value"])
            else:
                component_fut.set_result(component["stdout"])
            component_fut.state = "DONE"
            self._on_done(component["uid"])
        else:
            # Resolved outside the engine (e.g. set_result on the future):
            # release its dependents now that the backend reported it.
            logger.warning(
                "Attempted to handle an already finished component "
                f'"{component["uid"]}"'
            )
            self._on_done(component["uid"])

    def handle_component_failure(
        self,
        component: dict,
        component_fut: asyncio.Future,
        override_error_message: Union[str, Exception] = None,
    ) -> None:
        """Handles failure of a component (task or block) and sets the exception.

        Marks the component's future as failed by setting an exception derived from
        either a provided override error or the component's own recorded
        error/stderr. If the future is already resolved (e.g. outside the engine),
        logs a warning and releases the component's dependents.

        Args:
            component (dict): Dictionary with component details, including:
                - 'uid' (str): Unique component identifier
                - 'exception' or 'stderr': Error information from execution
            component_fut (asyncio.Future): Future to mark as failed.
            override_error_message (Union[str, Exception], optional): Custom
                error message or exception to set instead of the recorded error.

        Returns:
            None
        """
        if component_fut.done():
            logger.warning(
                f'Attempted to handle an already failed component "{component["uid"]}"'
            )
            self._on_done(component["uid"])  # it may have been resolved outside
            return

        # Determine the appropriate exception to set
        if override_error_message is not None:
            # If it's already an exception (like DependencyFailureError),
            # use it directly
            if isinstance(override_error_message, Exception):
                exception = override_error_message
            else:
                # If it's a string, wrap it in RuntimeError
                exception = RuntimeError(str(override_error_message))
        else:
            # Use the component's original exception or stderr
            original_error = (
                component.get("exception")
                or component.get("stderr")
                or "failed with unknown error"
            )

            # Ensure we have an Exception object
            if isinstance(original_error, Exception):
                exception = original_error
            else:
                # If it's a string (stderr) or any other type, wrap it in RuntimeError
                exception = RuntimeError(str(original_error))

        component_fut.set_exception(exception)
        component_fut.state = "FAILED"
        logger.warning("%s failed", component["uid"])
        self._on_done(component["uid"])

    def handle_component_cancellation(
        self, component: dict, component_fut: asyncio.Future
    ):
        """Handle cancellation of a component (task or block)."""
        if component_fut.done():
            # Already resolved, maybe outside the engine: release its dependents
            # (idempotent).
            self._on_done(component["uid"])
            return

        # cancel() would send a task running on the backend back to the backend,
        # which reports here. A future that the engine did not create has only
        # cancel().
        cancel = getattr(component_fut, "_cancel_locally", component_fut.cancel)
        result = cancel()
        component_fut.state = "CANCELLED"
        logger.info("%s canceled", component["uid"])
        self._on_done(component["uid"])
        return result

    @_debug_typechecked
    def task_callbacks(
        self, task: Any, state: str, service_callback: Optional[Callable] = None
    ) -> None:
        """Processes task state changes and invokes appropriate handlers.

        Handles state transitions for tasks, updates their futures, and triggers
        relevant state-specific handlers. Supports optional service-specific
        callbacks for extended functionality.

        Args:
            task (Union[dict, object]): Task object or dictionary containing task
                state information.
            state (str): New state of the task.
            service_callback (Optional[Callable], optional): Callback function
                for service tasks. Must be daemon-threaded to avoid blocking.
                It receives the component future, which it may resolve from
                its own thread. Defaults to None.

        Returns:
            None

        State Transitions:
            - DONE: Calls handle_component_success
            - RUNNING: Marks future as running
            - CANCELED: Cancels the future
            - FAILED: Calls handle_component_failure

        Logging:
            - Debug: Non-relevant state received
            - Info: Task state changes
            - Warning: Unknown task received

        Example:
            ::

                def service_ready_callback(future, task, state):
                    def wait_and_set():
                        try:
                            # Synchronous operation
                            future.set_result(info)
                        except Exception as e:
                            future.set_exception(e)
                    threading.Thread(target=wait_and_set, daemon=True).start()
        """
        if threading.get_ident() != self._loop_thread_id:
            # asyncio futures are not thread-safe, and a callback from another
            # thread would not wake the loop: finish on the loop thread, which
            # call_soon_threadsafe also wakes up immediately.
            self.loop.call_soon_threadsafe(
                self.task_callbacks, task, state, service_callback
            )
            return

        if (
            state not in self.task_states_map.terminal_states
            and state != self.task_states_map.RUNNING
        ):
            logger.debug("Non-relevant task state received: %s. Skipping state.", state)
            return

        task_obj = task
        if isinstance(task, dict):
            task_dct = task
        else:
            task_dct = task.as_dict()

        if (
            self._dispatched
            and task_dct["uid"] in self._dispatched
            and state in self.task_states_map.terminal_states
        ):
            # The task left the backend: the policy gets its slot back, with how it
            # ended and the resource use the backend observed, if it reports any
            self._dispatched.discard(task_dct["uid"])
            states = self.task_states_map
            outcome = (
                "DONE"
                if state == states.DONE
                else "FAILED"
                if state == states.FAILED
                else "CANCELLED"
            )
            if self._release(task_dct["uid"], outcome, task_dct.get("observed")):
                self._kick()
            if not self._dispatched and self._shutdown_event.is_set():
                self._unbind_policy()  # the backend has reported the last of them

        if task_dct["uid"] not in self.components:
            logger.warning(
                f"Received an unknown task and will skip it: {task_dct['uid']}"
            )
            return

        comp = self.components[task_dct["uid"]]
        task_fut = comp["future"]
        comp_desc = comp["description"]
        logger.debug("%s is in %s state", task_dct["uid"], state)

        if service_callback:
            # service tasks are marked done by a backend specific
            # mechanism that are provided during the callbacks only;
            # it may resolve the future from another thread
            service_callback(
                _ThreadSafeFuture(task_fut, self.loop, self._loop_thread_id),
                task_obj,
                state,
            )

        # A task the backend has finished has nothing left to cancel there
        if self._pending_cancels and state != self.task_states_map.RUNNING:
            self._pending_cancels.discard(task_fut)

        uid = task_dct["uid"]

        tel_attrs = (
            {
                "executable": comp_desc["_tel_executable"],
                "task_type": comp_desc["_tel_task_type"],
            }
            if self._telemetry is not None
            else None
        )

        if state == self.task_states_map.DONE:
            self.handle_component_success(task_dct, task_fut)
            if self._telemetry is not None:
                now = time.time()
                start = self._task_start_times.pop(
                    uid, self._task_submit_times.get(uid, now)
                )
                self._task_submit_times.pop(uid, None)
                self._emit(
                    "TaskCompleted",
                    task_id=uid,
                    workflow_id=task_dct.get("workflow_id"),
                    event_time=now,
                    duration_seconds=now - start,
                    attributes={
                        **tel_attrs,
                        **observed_attributes(task_dct.get("observed")),
                    },
                )
        elif state == self.task_states_map.RUNNING:
            # NOTE: with asyncio future the running state is
            # implicit: when a coroutine that awaits the future
            # is scheduled and started by the event loop, that's
            # when the "work" is running.
            # A task cancelled during submit keeps its CANCELLED state.
            if not task_fut.done():
                task_fut.state = "RUNNING"
            if self._telemetry is not None:
                now = time.time()
                self._task_start_times[uid] = now
                self._emit(
                    "TaskStarted",
                    task_id=uid,
                    workflow_id=task_dct.get("workflow_id"),
                    event_time=now,
                    attributes=tel_attrs,
                )
        elif state == self.task_states_map.CANCELED:
            self.handle_component_cancellation(task_dct, task_fut)
            if self._telemetry is not None:
                now = time.time()
                start = self._task_start_times.pop(
                    uid, self._task_submit_times.get(uid, now)
                )
                self._task_submit_times.pop(uid, None)
                self._emit(
                    "TaskCanceled",
                    task_id=uid,
                    workflow_id=task_dct.get("workflow_id"),
                    event_time=now,
                    duration_seconds=now - start,
                    attributes=tel_attrs,
                )
        elif state == self.task_states_map.FAILED:
            self.handle_component_failure(task_dct, task_fut)
            if self._telemetry is not None:
                now = time.time()
                start = self._task_start_times.pop(
                    uid, self._task_submit_times.get(uid, now)
                )
                self._task_submit_times.pop(uid, None)
                self._emit(
                    "TaskFailed",
                    task_id=uid,
                    workflow_id=task_dct.get("workflow_id"),
                    event_time=now,
                    duration_seconds=now - start,
                    error_type="unknown",
                    attributes={
                        **tel_attrs,
                        **observed_attributes(task_dct.get("observed")),
                    },
                )

    async def shutdown(self, skip_execution_backend: bool = False) -> None:
        """Shut the engine down, or wait for the shutdown already running.

        The engine shuts down once. The first call starts the shutdown; every later
        call waits for that same shutdown and returns when it has finished, also when
        a signal or an engine error started it (those start it without waiting). A
        call after it has finished returns at once.

        Every task and block that has not finished when the shutdown starts is
        cancelled right away, inside the call, so none can still complete in between.

        The first call's ``skip_execution_backend`` decides. A later call with a
        different value is logged and ignored: backends kept by
        ``skip_execution_backend=True`` stay running, and are shut down with their own
        ``shutdown()``.

        Cancelling a caller stops only that caller's wait (it gets
        ``asyncio.CancelledError``); the shutdown itself continues. If the shutdown
        fails or is cancelled, every caller waiting for it gets that outcome, it is
        logged at ERROR, and the next call starts it again. If other code cancels the
        shutdown itself, the waiters get ``asyncio.CancelledError`` although they were
        not cancelled (``asyncio.current_task().cancelling() == 0``).

        Args:
            skip_execution_backend (bool): If True, skips the shutdown of the
                execution backends (first call only).

        Raises:
            RuntimeError: If called from an event loop other than the engine's. From
                another thread use
                ``asyncio.run_coroutine_threadsafe(engine.shutdown(), engine.loop)``.
        """
        if asyncio.get_running_loop() is not self.loop:
            raise RuntimeError(
                "shutdown() must run on the engine's event loop; from another thread "
                "use asyncio.run_coroutine_threadsafe(engine.shutdown(), engine.loop)"
            )
        await asyncio.shield(self._request_shutdown(skip_execution_backend))

    def _request_shutdown(self, skip_execution_backend: bool = False) -> asyncio.Task:
        """Start the shutdown once and return its task; never waits.

        The first request cancels the components at once (_cancel_components()) and
        starts _shutdown_backends() as the shutdown task. Later requests return that
        task; a failed or cancelled one is started again. Used by shutdown(), the signal
        handler and the run loop's error path.
        """
        task = self._shutdown_task
        if task is None:
            self._shutdown_skips_backends = skip_execution_backend
        elif skip_execution_backend != self._shutdown_skips_backends:
            logger.info(
                "Shutdown already requested with skip_execution_backend=%s; "
                "ignoring %s",
                self._shutdown_skips_backends,
                skip_execution_backend,
            )
        if task is None or (
            task.done() and (task.cancelled() or task.exception() is not None)
        ):
            self._cancel_components()
            task = asyncio.create_task(
                self._shutdown_backends(self._shutdown_skips_backends),
                name=f"{self.uid}.shutdown",
            )
            task.add_done_callback(_log_shutdown_failure)
            self._shutdown_task = task
        return task

    def _cancel_components(self) -> None:
        """Cancel every unfinished task, block and registration, and the run loop.

        Runs in the caller of _request_shutdown(), before it yields to the loop, so no
        component that is unfinished when shutdown() is called can still complete.
        """
        logger.info("Initiating shutdown")
        # Signal components to exit
        self._shutdown_event.set()

        # cancel workflow futures (tasks and blocks)
        for comp in self.components.values():
            future = comp["future"]
            if not future.done():
                self.handle_component_cancellation(comp["description"], future)

        # cancel the futures of components that have not registered yet: an
        # executable or prompt task whose body is still running, or a dependent
        # waiting for its dependencies to register
        for future in list(self._pending_registrations):
            registration = getattr(future, "_registration", None)
            if registration is not None:
                registration.cancel()
            if not future.done():
                self.handle_component_cancellation({"uid": future.uid}, future)
        # A registration cancelled before it started never runs its finally
        self._pending_registrations.clear()

        # Cancel internal components task
        if not self._run_task.done():
            logger.debug(f"Shutting down run component")
            self._run_task.cancel()

    async def _shutdown_backends(self, skip_execution_backend: bool) -> None:
        """The shutdown task: wait for the run loop to stop, then shut the backends down.

        Started once by _request_shutdown(), after _cancel_components(). It waits up to
        5 seconds for the cancelled run loop, then shuts down every backend unless
        ``skip_execution_backend``.

        Args:
            skip_execution_backend (bool): If True, skips the shutdown of the
                execution backend.
        """
        # Wait for internal components shutdown to complete
        try:
            await asyncio.wait_for(self._run_task, timeout=5.0)
        except asyncio.TimeoutError:
            logger.warning("Timeout waiting for internal components to shutdown")
        except asyncio.CancelledError:
            logger.warning("Internal components shutdown cancelled")

        # Shutdown all registered execution backends
        if not skip_execution_backend and self._backends:
            try:
                await asyncio.gather(*[b.shutdown() for b in self._backends.values()])
            finally:
                self._release_policy()
            self._clear_internal_records()
            logger.debug("Shutting down execution backend completed")
        else:
            # The backend runs on: its reports give back the slots of the tasks
            # it took; the others never reach it
            self._release_policy(keep=self.resolved - self._submitting)
            logger.warning("Skipping execution backend shutdown as requested")

        logger.info("Shutdown completed for all components.")

    def _release_policy(
        self, keep: Any = (), state: Optional[str] = "CANCELLED"
    ) -> None:
        """Takes this engine's tasks out of the policy, as the engine shuts down.

        A task still in flight is released as ``state``, unless it is in ``keep``:
        the backend took it and will report it. The policy is free for another
        engine once it holds none of this engine's tasks.
        """
        if self._policy is None:
            return
        for uid in self._held:
            self._release(uid, None)
        self._held.clear()
        for uid in [uid for uid in self._dispatched if uid not in keep]:
            self._dispatched.discard(uid)
            self._release(uid, state)
        if not self._dispatched:
            self._unbind_policy()

    def _unbind_policy(self) -> None:
        if _POLICY_ENGINES.get(self._policy_id) is self:
            del _POLICY_ENGINES[self._policy_id]
