import asyncio
import logging
import time
from contextlib import asynccontextmanager

import pytest

from radical.asyncflow import NoopExecutionBackend, WorkflowEngine
from radical.asyncflow.workflow_manager import _BLOCK_CANCELLED


class ParkingBackend(NoopExecutionBackend):
    """Parks submitted tasks as RUNNING; cancel_task reports CANCELED.

    The first `refuse` cancels return False (the backend could not cancel).
    """

    def __init__(self, name, refuse=0):
        super().__init__(name=name)
        self.cancelled = []
        self.parked = {}
        self.refuse = refuse

    async def submit_tasks(self, tasks):
        for t in tasks:
            self.parked[t["uid"]] = t
            self._callback_func(t, "RUNNING")

    async def cancel_task(self, uid):
        self.cancelled.append(uid)
        if self.refuse:
            self.refuse -= 1
            return False
        task = self.parked.pop(uid, None)
        if task is None:
            return False
        self._callback_func(task, "CANCELED")
        return True

    def finish(self, uid, state="DONE"):
        task = self.parked.pop(uid)
        task["return_value"] = task["stdout"] = "finished"
        if state == "FAILED":
            task["exception"] = RuntimeError("member failed")
        self._callback_func(task, state)


class RefusingBackend(ParkingBackend):
    """Parks submitted tasks as RUNNING; cancel_task always returns False."""

    async def cancel_task(self, uid):
        self.cancelled.append(uid)
        return False


class FailingBackend(ParkingBackend):
    """Parks submitted tasks as RUNNING; cancel_task always raises."""

    async def cancel_task(self, uid):
        self.cancelled.append(uid)
        raise RuntimeError("cancel failed")


class TooLateBackend(ParkingBackend):
    """The task finishes as its cancel arrives, so cancel_task returns False."""

    async def cancel_task(self, uid):
        self.cancelled.append(uid)
        self.finish(uid)
        return False


class TooLateFailingBackend(ParkingBackend):
    """The task finishes as its cancel arrives, and cancel_task raises, as a backend
    does for a task it has forgotten."""

    async def cancel_task(self, uid):
        self.cancelled.append(uid)
        self.finish(uid)
        raise ValueError(f"Task {uid} not found")


async def _settle(*futs):
    """Waits until all futs are done (fails after 10 s)."""
    await asyncio.wait_for(asyncio.wait(futs), timeout=10)


async def _wait_running(engine, fut):
    for _ in range(500):
        if hasattr(fut, "task") and fut.uid in engine.running:
            return
        await asyncio.sleep(0.01)
    raise AssertionError("task never ran")


async def _run(target):
    first, second = ParkingBackend("first"), ParkingBackend("second")
    engine = await WorkflowEngine.create(backend=[first, second])
    try:

        @engine.function_task(backend=target)
        async def slow():
            return 1

        @engine.function_task
        async def dependent(x):
            return 2

        fut = slow()
        dep = dependent(fut)
        await _wait_running(engine, fut)
        assert fut.cancel() is True
        await _settle(fut, dep)
        return first, second, fut, dep
    finally:
        await engine.shutdown()


async def test_cancel_reaches_task_backend():
    first, second, fut, dep = await _run("second")
    assert second.cancelled == [fut.uid]
    assert first.cancelled == []
    assert fut.cancelled() and fut.state == "CANCELLED"
    assert dep.cancelled()


async def test_cancel_default_backend_task():
    first, second, fut, dep = await _run(None)
    assert first.cancelled == [fut.uid]
    assert second.cancelled == []
    assert fut.cancelled()
    assert dep.cancelled()


async def test_block_cancel_reaches_member_backend():
    first, second = ParkingBackend("first"), ParkingBackend("second")
    engine = await WorkflowEngine.create(backend=[first, second])
    try:

        @engine.function_task(backend="second")
        async def slow():
            return 1

        holder = {}

        @engine.block
        async def blk():
            holder["fut"] = slow()
            return await holder["fut"]

        b = blk()
        for _ in range(500):
            f = holder.get("fut")
            if f is not None and hasattr(f, "task") and f.uid in engine.running:
                break
            await asyncio.sleep(0.01)
        b.cancel()
        await _settle(holder["fut"])
        # sent once, although the cascade reaches the member twice
        assert second.cancelled == [holder["fut"].uid]
        assert first.cancelled == []
        assert holder["fut"].cancelled()
    finally:
        await engine.shutdown()


async def test_failed_backend_cancel_can_be_retried():
    first, second = ParkingBackend("first"), ParkingBackend("second", refuse=1)
    engine = await WorkflowEngine.create(backend=[first, second])
    try:

        @engine.function_task(backend="second")
        async def slow():
            return 1

        fut = slow()
        await _wait_running(engine, fut)
        assert fut.cancel() is True  # refused by the backend
        for _ in range(500):  # until the refusal is recorded
            if second.cancelled and not fut._cancel_sent:
                break
            await asyncio.sleep(0.01)
        assert not fut.done()
        assert fut.cancel() is True  # sent again, now accepted
        await _settle(fut)
        assert second.cancelled == [fut.uid, fut.uid]
        assert fut.cancelled()
    finally:
        await engine.shutdown()


class RaisingBackend(ParkingBackend):
    """The first cancel raises; later ones behave."""

    async def cancel_task(self, uid):
        if not self.cancelled:
            self.cancelled.append(uid)
            raise RuntimeError("boom")
        return await super().cancel_task(uid)


class HangingBackend(ParkingBackend):
    """The first cancel never returns until it is cancelled; later ones behave."""

    async def cancel_task(self, uid):
        if not self.cancelled:
            self.cancelled.append(uid)
            self.sender = asyncio.current_task()
            await asyncio.Event().wait()
        return await super().cancel_task(uid)


async def _running(backend):
    engine = await WorkflowEngine.create(backend=backend)

    @engine.function_task
    async def slow():
        return 1

    fut = slow()
    await _wait_running(engine, fut)
    return engine, fut


async def test_raising_backend_cancel_is_logged_and_retried(caplog):
    backend = RaisingBackend("only")
    engine, fut = await _running(backend)
    try:
        with caplog.at_level(logging.WARNING):
            assert fut.cancel() is True
            await asyncio.sleep(0.01)
        assert "boom" in caplog.text
        assert not fut.done()
        assert fut.cancel() is True  # sent again, now accepted
        await _settle(fut)
        assert backend.cancelled == [fut.uid, fut.uid]
    finally:
        await engine.shutdown()


async def test_cancelled_send_is_retried():
    backend = HangingBackend("only")
    engine, fut = await _running(backend)
    try:
        assert fut.cancel() is True
        await asyncio.sleep(0.01)
        backend.sender.cancel()
        await asyncio.sleep(0.01)
        assert fut.cancel() is True
        await _settle(fut)
        assert backend.cancelled == [fut.uid, fut.uid]
    finally:
        await engine.shutdown()


async def test_cancel_that_could_not_be_sent_is_retried():
    backend = ParkingBackend("only")
    engine, fut = await _running(backend)
    try:
        # no running loop in a worker thread: create_task raises
        with pytest.raises(RuntimeError):
            await asyncio.to_thread(fut.cancel)
        assert fut.cancel() is True
        await _settle(fut)
        assert backend.cancelled == [fut.uid]
    finally:
        await engine.shutdown()


async def _cancel_block_on_uncancellable_member(
    backend, end_state="DONE", wait=None, from_outside=False
):
    """Cancels a block whose body awaits a task the backend does not cancel, then ends
    that task with end_state.

    Args:
        wait: gives what the body awaits, from the task's future and holder.
        from_outside: the task is not a member of the block.

    Returns:
        What the body did.
    """
    engine = await WorkflowEngine.create(backend=backend)
    try:

        @engine.function_task
        async def slow():
            return 1

        holder = {"resumed": False, "caught": None}
        outside = slow() if from_outside else None

        @engine.block
        async def blk():
            holder["body"] = asyncio.current_task()
            holder["fut"] = outside or slow()
            try:
                await (wait(holder["fut"], holder) if wait else holder["fut"])
            except BaseException as e:
                holder["caught"] = e
                raise
            holder["resumed"] = True

        b = blk()
        await _until(lambda: "fut" in holder)
        fut = holder["fut"]
        await _wait_running(engine, fut)
        b.cancel()
        await _until(lambda: backend.cancelled and not fut._cancel_sent)
        assert b.cancelled() and b.state == "CANCELLED"
        assert fut.state == "RUNNING"
        backend.finish(fut.uid, end_state)
        await _settle(fut, holder["body"])
        return holder
    finally:
        await engine.shutdown()


def _assert_body_stopped(holder):
    assert holder["resumed"] is False
    assert holder["body"].cancelled()
    assert isinstance(holder["caught"], asyncio.CancelledError)


async def test_block_body_stops_when_backend_refuses_member_cancel():
    holder = await _cancel_block_on_uncancellable_member(RefusingBackend("r"))
    _assert_body_stopped(holder)
    assert holder["fut"].state == "DONE"  # as the backend reported it


async def test_block_body_stops_when_backend_fails_member_cancel():
    holder = await _cancel_block_on_uncancellable_member(FailingBackend("r"))
    _assert_body_stopped(holder)
    assert holder["fut"].state == "DONE"


async def test_block_body_gets_cancelled_not_the_failure_of_its_member():
    holder = await _cancel_block_on_uncancellable_member(
        RefusingBackend("r"), end_state="FAILED"
    )
    _assert_body_stopped(holder)
    assert holder["fut"].state == "FAILED"


async def test_block_body_stops_on_a_task_from_outside_the_block():
    holder = await _cancel_block_on_uncancellable_member(
        RefusingBackend("r"), from_outside=True
    )
    _assert_body_stopped(holder)


async def test_block_body_stops_in_wait_for():
    holder = await _cancel_block_on_uncancellable_member(
        RefusingBackend("r"), wait=lambda fut, _: asyncio.wait_for(fut, 60)
    )
    _assert_body_stopped(holder)


async def test_block_body_stops_in_a_task_it_awaits():
    async def helper(fut, holder):
        await fut
        holder["helper_resumed"] = True

    holder = await _cancel_block_on_uncancellable_member(
        RefusingBackend("r"),
        wait=lambda fut, holder: asyncio.create_task(helper(fut, holder)),
    )
    _assert_body_stopped(holder)
    assert "helper_resumed" not in holder


async def test_block_body_stops_in_a_gather_of_helpers():
    async def helper(fut, holder, key):
        await fut
        holder[key] = True

    holder = await _cancel_block_on_uncancellable_member(
        RefusingBackend("r"),
        wait=lambda fut, holder: asyncio.gather(
            helper(fut, holder, "a_resumed"), helper(fut, holder, "b_resumed")
        ),
    )
    _assert_body_stopped(holder)
    assert "a_resumed" not in holder and "b_resumed" not in holder


async def test_refused_member_of_a_cancelled_block_can_be_cancelled_again():
    backend = ParkingBackend("p", refuse=99)
    engine = await WorkflowEngine.create(backend=backend)
    try:

        @engine.function_task
        async def slow():
            return 1

        holder = {}

        @engine.block
        async def blk():
            holder["body"] = asyncio.current_task()
            holder["fut"] = slow()
            await holder["fut"]

        b = blk()
        await _until(lambda: "fut" in holder)
        fut = holder["fut"]
        await _wait_running(engine, fut)
        b.cancel()
        await _until(lambda: backend.cancelled and not fut._cancel_sent)
        backend.refuse = 0
        assert fut.cancel() is True  # sent again, now accepted
        await _settle(fut, holder["body"])
        assert fut.cancelled() and holder["body"].cancelled()
    finally:
        await engine.shutdown()


async def test_member_ending_does_not_interrupt_cleanup_of_a_cancelled_block():
    backend = RefusingBackend("r")
    engine = await WorkflowEngine.create(backend=backend)
    try:

        @engine.function_task
        async def slow():
            return 1

        holder = {"cleaned_up": False}
        release = asyncio.Event()

        @engine.block
        async def blk():
            holder["body"] = asyncio.current_task()
            holder["fut"] = slow()
            try:
                await asyncio.Event().wait()  # not the member
            finally:
                await release.wait()
                holder["cleaned_up"] = True

        b = blk()
        await _until(lambda: "fut" in holder)
        fut = holder["fut"]
        await _wait_running(engine, fut)
        b.cancel()
        await _until(lambda: backend.cancelled and not fut._cancel_sent)
        backend.finish(fut.uid)
        await _settle(fut)
        await asyncio.sleep(0)  # the body's wakeup, if the member's end caused one
        release.set()
        await _settle(holder["body"])
        assert holder["cleaned_up"] is True
    finally:
        await engine.shutdown()


async def _cancel_running_task(backend):
    engine = await WorkflowEngine.create(backend=backend)
    try:

        @engine.function_task
        async def slow():
            return 1

        fut = slow()
        await _wait_running(engine, fut)
        fut.cancel()
        await _until(lambda: backend.cancelled and not fut._cancel_sent)
        return fut
    finally:
        await engine.shutdown()


async def test_refused_cancel_is_logged(caplog):
    with caplog.at_level(logging.WARNING, "radical.asyncflow.workflow_manager"):
        fut = await _cancel_running_task(RefusingBackend("r"))
    assert f"Backend refused to cancel {fut.uid}" in caplog.text


@pytest.mark.parametrize("backend_class", [TooLateBackend, TooLateFailingBackend])
async def test_cancel_of_a_task_that_just_finished_is_not_logged(caplog, backend_class):
    with caplog.at_level(logging.WARNING, "radical.asyncflow.workflow_manager"):
        fut = await _cancel_running_task(backend_class("t"))
    assert fut.state == "DONE"
    assert "refused" not in caplog.text
    assert "failed" not in caplog.text


async def test_a_msg_with_the_block_cancel_text_is_an_ordinary_cancel():
    backend = RefusingBackend("r")
    engine, fut = await _running(backend)
    try:
        msg = " ".join(["block", "cancelled"])
        assert msg == _BLOCK_CANCELLED and msg is not _BLOCK_CANCELLED
        assert fut.cancel(msg) is True  # sent, as any cancel of a running task
        backend.finish(fut.uid)
        await _settle(fut)
        assert fut.state == "DONE"
    finally:
        await engine.shutdown()


class YieldingBackend(ParkingBackend):
    """Parks a task, then suspends once more inside submit_tasks."""

    async def submit_tasks(self, tasks):
        await super().submit_tasks(tasks)
        await asyncio.sleep(0)


class GatedBackend(ParkingBackend):
    """Stays inside submit_tasks until `gate` is set.

    With `park_first` it knows the tasks while it waits; without it, only once the gate
    opens. As Dragon's does, its cancel_task raises for a uid it does not know.
    """

    def __init__(self, name, park_first=True, refuse=0):
        super().__init__(name, refuse=refuse)
        self.park_first = park_first
        self.submitting = asyncio.Event()
        self.gate = asyncio.Event()

    async def submit_tasks(self, tasks):
        if self.park_first:
            await super().submit_tasks(tasks)
        self.submitting.set()
        await self.gate.wait()
        if not self.park_first:
            await super().submit_tasks(tasks)

    async def cancel_task(self, uid):
        if uid not in self.parked:
            self.cancelled.append(uid)
            raise ValueError(f"Task {uid} not found")
        return await super().cancel_task(uid)


@asynccontextmanager
async def _submitting(routed=True, **kwargs):
    """Yields a task held inside the submit_tasks of a GatedBackend.

    Args:
        routed: The task names that backend, so submit gathers the backends' submits;
            otherwise it is the default backend, which submit awaits directly.
        kwargs: For the GatedBackend.
    """
    gated, other = GatedBackend("gated", **kwargs), ParkingBackend("other")
    backends = [other, gated] if routed else [gated, other]
    engine = await WorkflowEngine.create(backend=backends)
    try:

        @engine.function_task(backend="gated" if routed else None)
        async def slow():
            return 1

        fut = slow()
        await asyncio.wait_for(gated.submitting.wait(), timeout=10)
        assert fut.uid not in engine.running
        yield engine, gated, other, fut
    finally:
        gated.gate.set()
        await engine.shutdown()


async def _until(condition):
    """Waits for condition at every loop step (fails after 10 s)."""
    deadline = time.monotonic() + 10
    while not condition():
        assert time.monotonic() < deadline, "condition never met"
        await asyncio.sleep(0)


async def test_cancel_during_submit_reaches_backend():
    first, second = ParkingBackend("first"), YieldingBackend("second")
    engine = await WorkflowEngine.create(backend=[first, second])
    try:

        @engine.function_task(backend="second")
        async def slow():
            return 1

        fut = slow()
        await _until(lambda: second.parked)  # the window lasts only a few steps
        assert fut.uid not in engine.running
        assert fut.cancel() is True
        assert fut.cancelled() and fut.state == "CANCELLED"
        await _until(lambda: second.cancelled)
        assert second.cancelled == [fut.uid]
        assert first.cancelled == []
        assert not second.parked
    finally:
        await engine.shutdown()


@pytest.mark.parametrize("routed", [True, False])
async def test_cancel_during_submit_is_sent_when_submit_returns(routed):
    # The backend does not know the task until its submit ends: a cancel sent
    # during submit would raise there, and the task would run on.
    async with _submitting(routed, park_first=False) as (_, gated, other, fut):
        assert fut.cancel() is True
        await asyncio.sleep(0.02)
        assert gated.cancelled == []
        gated.gate.set()
        await _until(lambda: gated.cancelled)
        assert gated.cancelled == [fut.uid]
        assert other.cancelled == []
        assert not gated.parked
        # the RUNNING the backend reported after the cancel did not change it
        assert fut.state == "CANCELLED"


@pytest.mark.parametrize("in_block", [False, True])
async def test_cancel_during_submit_is_sent_for_each_task_of_a_batch(in_block):
    gated, other = GatedBackend("gated"), ParkingBackend("other")
    engine = await WorkflowEngine.create(backend=[other, gated])
    try:

        @engine.function_task(backend="gated")
        async def slow():
            return 1

        futs = []

        @engine.block
        async def blk():
            futs.extend(slow() for _ in range(5))
            return await asyncio.gather(*futs)

        if in_block:
            b = blk()
        else:
            futs.extend(slow() for _ in range(5))
        await asyncio.wait_for(gated.submitting.wait(), timeout=10)
        assert len(gated.parked) == 5  # one batch
        if in_block:
            b.cancel()
        else:
            for f in futs:
                f.cancel()
        gated.gate.set()
        await _until(lambda: gated.cancelled)
        await asyncio.sleep(0.02)
        assert sorted(gated.cancelled) == sorted(f.uid for f in futs)
        assert not gated.parked
        assert all(f.cancelled() for f in futs)
    finally:
        gated.gate.set()
        await engine.shutdown()


async def test_cancel_during_submit_cancels_dependents():
    gated, other = GatedBackend("gated"), ParkingBackend("other")
    engine = await WorkflowEngine.create(backend=[other, gated])
    try:

        @engine.function_task(backend="gated")
        async def slow():
            return 1

        @engine.function_task
        async def dependent(x):
            return 2

        fut = slow()
        dep = dependent(fut)
        await asyncio.wait_for(gated.submitting.wait(), timeout=10)
        fut.cancel()
        gated.gate.set()
        await _settle(dep)
        assert dep.cancelled()
    finally:
        await engine.shutdown()


async def test_repeated_cancel_during_submit_sends_once():
    async with _submitting() as (_, gated, _, fut):
        assert fut.cancel() is True
        assert fut.cancel() is False  # as for any cancelled future
        gated.gate.set()
        await _until(lambda: gated.cancelled)
        await asyncio.sleep(0.02)
        assert gated.cancelled == [fut.uid]


@pytest.mark.parametrize("state", ["DONE", "FAILED", "CANCELED"])
async def test_task_finishing_during_submit_is_not_sent_a_cancel(state):
    async with _submitting() as (engine, gated, _, fut):
        assert fut.cancel() is True
        task = gated.parked.pop(fut.uid)
        task["return_value"] = 1
        gated._callback_func(task, state)
        assert not engine._pending_cancels
        gated.gate.set()
        await asyncio.sleep(0.02)
        assert gated.cancelled == []


async def test_failed_cancel_during_submit_is_logged(caplog):
    async with _submitting() as (_, gated, _, fut):
        assert fut.cancel() is True
        del gated.parked[fut.uid]  # finished, but not reported
        with caplog.at_level(logging.WARNING):
            gated.gate.set()
            await _until(lambda: gated.cancelled)
        assert "on its backend failed" in caplog.text


async def test_refused_cancel_during_submit_is_logged(caplog):
    async with _submitting(refuse=1) as (_, gated, _, fut):
        assert fut.cancel() is True
        with caplog.at_level(logging.INFO, logger="radical.asyncflow.workflow_manager"):
            gated.gate.set()
            await _until(lambda: gated.cancelled)
        assert "refused to cancel" in caplog.text
        assert fut.uid in gated.parked  # it runs on


async def test_block_cancel_during_member_submit():
    first, second = ParkingBackend("first"), GatedBackend("second")
    engine = await WorkflowEngine.create(backend=[first, second])
    try:

        @engine.function_task(backend="second")
        async def slow():
            return 1

        holder = {}

        @engine.block
        async def blk():
            holder["fut"] = slow()
            return await holder["fut"]

        b = blk()
        await asyncio.wait_for(second.submitting.wait(), timeout=10)
        b.cancel()
        second.gate.set()
        await _until(lambda: second.cancelled)
        await asyncio.sleep(0.02)
        # sent once, although the cascade reaches the member twice
        assert second.cancelled == [holder["fut"].uid]
        assert first.cancelled == []
        assert holder["fut"].cancelled()
        assert b.cancelled()
    finally:
        await engine.shutdown()


async def test_cancel_waiting_for_a_submit_of_others_stays_local():
    async with _submitting() as (engine, gated, other, fut):

        @engine.function_task(backend="other")
        async def later(x):
            return 2

        waiting = later(fut)
        await _until(lambda: hasattr(waiting, "task"))
        assert waiting.cancel() is True
        assert not engine._pending_cancels
        gated.gate.set()
        await asyncio.sleep(0.02)
        assert other.cancelled == []


async def test_shutdown_during_submit_with_cancel_held():
    first, second = ParkingBackend("first"), GatedBackend("second")
    engine = await WorkflowEngine.create(backend=[first, second])

    @engine.function_task(backend="second")
    async def slow():
        return 1

    fut = slow()
    await asyncio.wait_for(second.submitting.wait(), timeout=10)
    assert fut.cancel() is True
    await engine.shutdown()
    assert fut.cancelled() and fut.state == "CANCELLED"
    assert second.cancelled == []  # the backend's shutdown stops what it holds
