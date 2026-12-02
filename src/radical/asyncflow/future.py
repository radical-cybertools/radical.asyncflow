"""The future a task or block returns when it is called."""

from __future__ import annotations

import asyncio
import logging

# Named after workflow_manager, where this class was defined before: its log lines
# keep the logger that callers set levels on.
logger = logging.getLogger("radical.asyncflow.workflow_manager")


# The msg of the Task.cancel() that stops the body of a cancelled block. cancel()
# compares it by identity on purpose: a caller's own msg with the same text is an
# ordinary cancel. A body that passes this one on, as in other.cancel(*exc.args),
# gets False from a running task instead of True; the cancel is still sent.
_BLOCK_CANCELLED = "block cancelled"


class _ComponentFuture(asyncio.Future):
    """Future of a task or block, as returned when it is called.

    `cancel()` is a method of the class, not a patch on each future: it adds no memory
    per future, and a reference bound before the component registers, such as
    `loop.call_later(t, fut.cancel)`, behaves like one bound after it.
    """

    __slots__ = ()

    # Set while a backend cancel is in flight or has been accepted; see cancel()
    _cancel_sent = False

    def cancel(self, msg=None):
        """Cancels the component, on the execution backend if it runs there.

        A task running on the backend is cancelled there, and the backend reports
        the cancellation through `task_callbacks`. Any other component is cancelled
        here. One being submitted is also cancelled on its backend, once `submit`
        returns. One that has not registered also has its registration cancelled, so
        it never registers and an executable or prompt task's body stops.

        Returns True if the component was cancelled or the backend was asked to. As
        with `Task.cancel()`, that is a request: the backend may refuse it, and a
        task awaiting this future then resumes when it ends. A cancelled block's body
        does not.
        """
        if msg is _BLOCK_CANCELLED:
            # From the task of a cancelled block, directly or through what its body
            # awaits. That body must stop whatever the backend answers, and True
            # would leave it to this future to end cancelled. So this answers only
            # for what has happened: on False, Task.cancel() cancels the task itself,
            # and it raises CancelledError here when this future ends, however it
            # ends.
            self.cancel()
            return self.cancelled()

        engine = self._engine
        if not self.done() and hasattr(self, "task") and self.uid in engine.running:
            # NOTE: Returning True means cancellation was requested/scheduled,
            # but not guaranteed.
            # This follows asyncio.Task.cancel() behavior, which is best-effort.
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
        if not self._cancel_locally(msg):
            return False
        registration = getattr(self, "_registration", None)
        if registration is not None:
            registration.cancel()
            # A registration cancelled before it started never runs its finally.
            engine._pending_registrations.discard(self)
        if hasattr(self, "task") and self.uid in engine.resolved:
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
            # Too late if the task has ended: a backend may then have forgotten it
            # and raise, as RHAPSODY's Dragon backend does. A future cancelled
            # during submit is done while its task may still run.
            ended = self.done() and not self.cancelled()
            level = logging.DEBUG if ended else logging.WARNING
            logger.log(level, "Cancelling %s on its backend failed: %r", self.uid, e)
        else:
            if accepted is False and self.cancelled():
                # Cancelled during submit: the future says CANCELLED, so say it here
                logger.info(
                    "Backend refused to cancel %s, which was cancelled during submit:"
                    " it may still run",
                    self.uid,
                )
            elif accepted is False and not self.done():  # refused, not too late
                logger.warning("Backend refused to cancel %s", self.uid)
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
