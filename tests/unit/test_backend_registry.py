"""Backend names when an engine is created with several backends.

The engine routes tasks by backend name, so with two or more backends the caller has to
name each one. Backends record that in ``name_is_explicit``.
"""

import asyncio
import logging

import pytest

from radical.asyncflow import (
    LocalExecutionBackend,
    NoopExecutionBackend,
    WorkflowEngine,
)


class RecordingBackend(NoopExecutionBackend):
    """Records the uids it is given and counts shutdowns."""

    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.received = []
        self.shutdowns = 0

    async def submit_tasks(self, tasks):
        self.received.extend(t["uid"] for t in tasks)
        await super().submit_tasks(tasks)

    async def shutdown(self):
        self.shutdowns += 1


class FlaglessBackend(RecordingBackend):
    """A backend that does not record whether it was named."""

    def __init__(self, name):
        super().__init__(name=name)
        del self.name_is_explicit


class SlowShutdownBackend(RecordingBackend):
    async def shutdown(self):
        await asyncio.sleep(0.05)
        await super().shutdown()


class FailingShutdownBackend(RecordingBackend):
    async def shutdown(self):
        await super().shutdown()
        raise RuntimeError("shutdown blew up")


def assert_not_attached(*backends):
    for backend in backends:
        assert not backend.is_attached
        assert backend.attached_to == []


# ---------------------------------------------------------------------------
# What the built-in backends record
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
@pytest.mark.parametrize("cls", [LocalExecutionBackend, NoopExecutionBackend])
@pytest.mark.parametrize(
    "kwargs, name, explicit",
    [
        ({}, "default", False),
        ({"name": None}, "default", False),
        ({"name": ""}, "default", False),
        ({"name": "gpu"}, "gpu", True),
        ({"name": "default"}, "default", True),
    ],
)
async def test_builtin_backend_records_whether_it_was_named(
    cls, kwargs, name, explicit
):
    backend = cls(**kwargs)

    assert backend.name == name
    assert backend.name_is_explicit is explicit
    await backend.shutdown()


# ---------------------------------------------------------------------------
# Rejected
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "names",
    [(None, None), ("compute", None), (None, "compute"), ("a", "b", None)],
)
async def test_create_rejects_unnamed_backend_among_several(names):
    backends = [NoopExecutionBackend(name=n) for n in names]

    with pytest.raises(ValueError, match="no name given"):
        await WorkflowEngine.create(backend=backends)

    assert_not_attached(*backends)


@pytest.mark.asyncio
async def test_create_rejects_two_backends_with_same_name():
    backends = [NoopExecutionBackend(name="gpu"), NoopExecutionBackend(name="gpu")]

    with pytest.raises(ValueError, match="positions 0, 1: same name 'gpu'"):
        await WorkflowEngine.create(backend=backends)

    assert_not_attached(*backends)


@pytest.mark.asyncio
@pytest.mark.parametrize("flagless_first", [True, False])
async def test_create_rejects_backend_without_the_flag_among_several(flagless_first):
    backends = [FlaglessBackend("old"), NoopExecutionBackend(name="new")]
    if not flagless_first:
        backends.reverse()
    position = 0 if flagless_first else 1

    with pytest.raises(ValueError, match=f"position {position}.*name_is_explicit"):
        await WorkflowEngine.create(backend=backends)

    assert_not_attached(*backends)


@pytest.mark.asyncio
async def test_rejection_names_every_offending_backend():
    backends = [
        NoopExecutionBackend(),
        NoopExecutionBackend(name="ok"),
        RecordingBackend(),
    ]

    with pytest.raises(ValueError) as error:
        await WorkflowEngine.create(backend=backends)

    message = str(error.value)
    assert "position 0, NoopExecutionBackend" in message
    assert "position 2, RecordingBackend" in message
    assert "position 1" not in message


@pytest.mark.asyncio
async def test_create_rejects_unnamed_rhapsody_backend():
    rhapsody = pytest.importorskip("rhapsody.backends")
    unnamed = await rhapsody.ConcurrentExecutionBackend()
    if not hasattr(unnamed, "name_is_explicit"):
        pytest.skip("this RHAPSODY does not record whether a backend was named")
    named = await rhapsody.ConcurrentExecutionBackend(name="gpu")

    with pytest.raises(ValueError, match="position 0.*no name given"):
        await WorkflowEngine.create(backend=[unnamed, named])

    assert unnamed.executor._shutdown and named.executor._shutdown


# ---------------------------------------------------------------------------
# A rejected create() shuts the backends down
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_rejection_shuts_down_every_distinct_backend_once():
    unnamed = RecordingBackend()
    named = RecordingBackend(name="compute")

    with pytest.raises(ValueError):
        await WorkflowEngine.create(backend=[unnamed, named, unnamed])

    assert unnamed.shutdowns == named.shutdowns == 1


@pytest.mark.asyncio
async def test_rejection_waits_for_a_slow_shutdown():
    backends = [SlowShutdownBackend(), SlowShutdownBackend()]

    with pytest.raises(ValueError):
        await WorkflowEngine.create(backend=backends)

    assert [b.shutdowns for b in backends] == [1, 1]


@pytest.mark.no_engine_invariants  # the failed shutdown is logged at ERROR
@pytest.mark.asyncio
async def test_failing_shutdown_is_logged_and_keeps_the_rejection(caplog):
    failing = FailingShutdownBackend()
    slow = SlowShutdownBackend(name="compute")

    with pytest.raises(ValueError, match="position 0, FailingShutdownBackend"):
        await WorkflowEngine.create(backend=[failing, slow])

    assert failing.shutdowns == slow.shutdowns == 1
    errors = [r for r in caplog.records if r.levelno == logging.ERROR]
    assert len(errors) == 1
    assert "'default'" in errors[0].getMessage()
    assert str(errors[0].exc_info[1]) == "shutdown blew up"


@pytest.mark.asyncio
async def test_rejection_reason_is_logged_before_a_shutdown_that_hangs(caplog):
    entered, release = asyncio.Event(), asyncio.Event()

    class HangingShutdownBackend(RecordingBackend):
        async def shutdown(self):
            entered.set()
            await release.wait()

    create = asyncio.create_task(
        WorkflowEngine.create(
            backend=[HangingShutdownBackend(), NoopExecutionBackend(name="ok")]
        )
    )
    await asyncio.wait_for(entered.wait(), timeout=5)

    assert not create.done()
    warnings = [r for r in caplog.records if r.levelno == logging.WARNING]
    assert any("position 0, HangingShutdownBackend" in r.getMessage() for r in warnings)

    release.set()
    with pytest.raises(ValueError, match="no name given"):
        await create


@pytest.mark.asyncio
async def test_backends_of_a_rejected_create_can_be_shut_down_again():
    backends = [await LocalExecutionBackend(), await LocalExecutionBackend()]

    with pytest.raises(ValueError):
        await WorkflowEngine.create(backend=backends)

    for backend in backends:
        assert backend.executor._shutdown
        await backend.shutdown()


# ---------------------------------------------------------------------------
# Accepted
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
@pytest.mark.parametrize("as_list", [False, True])
@pytest.mark.parametrize("make", [NoopExecutionBackend, lambda: FlaglessBackend("old")])
async def test_single_backend_needs_neither_a_name_nor_the_flag(make, as_list):
    backend = make()

    engine = await WorkflowEngine.create(backend=[backend] if as_list else backend)

    assert engine.backend is backend
    await engine.shutdown()


@pytest.mark.asyncio
async def test_same_unnamed_instance_listed_twice_is_one_backend():
    backend = RecordingBackend()

    engine = await WorkflowEngine.create(backend=[backend, backend])

    assert list(engine._backends.values()) == [backend]
    assert backend.shutdowns == 0
    await engine.shutdown()
    assert backend.shutdowns == 1


@pytest.mark.asyncio
async def test_typed_default_name_is_accepted():
    backends = [NoopExecutionBackend(name="default"), NoopExecutionBackend(name="ai")]

    engine = await WorkflowEngine.create(backend=backends)

    assert list(engine._backends) == ["default", "ai"]
    await engine.shutdown()


@pytest.mark.asyncio
async def test_unhashable_backends_are_accepted():
    class UnhashableBackend(RecordingBackend):
        __hash__ = None

    backends = [UnhashableBackend(name="a"), UnhashableBackend(name="b")]

    engine = await WorkflowEngine.create(backend=backends)

    assert list(engine._backends) == ["a", "b"]
    await engine.shutdown()


@pytest.mark.asyncio
async def test_named_backends_each_get_their_own_tasks_at_scale():
    backend0 = RecordingBackend(name="backend0")
    backend1 = RecordingBackend(name="backend1")
    engine = await WorkflowEngine.create(backend=[backend0, backend1])
    assert backend0.shutdowns == backend1.shutdowns == 0

    @engine.function_task(backend="backend0")
    async def on_first():
        pass

    @engine.function_task(backend="backend1")
    async def on_second():
        pass

    futures = [task() for _ in range(1000) for task in (on_first, on_second)]
    await asyncio.wait_for(asyncio.gather(*futures), timeout=60)

    assert len(backend0.received) == len(set(backend0.received)) == 1000
    assert len(backend1.received) == len(set(backend1.received)) == 1000
    assert not set(backend0.received) & set(backend1.received)
    await engine.shutdown()
    assert backend0.shutdowns == backend1.shutdowns == 1
