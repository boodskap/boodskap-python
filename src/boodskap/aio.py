# SPDX-License-Identifier: Apache-2.0
"""The asyncio client: `await thing.send(...)` returns when the API has accepted the message.

    import boodskap.aio
    thing = boodskap.aio.connect(SPACE_ADDRESS, THING_TOKEN)
    await thing.send({"temperature": 21.5})
"""
import asyncio
import inspect
from collections import deque
from typing import Any, Awaitable, Callable, Deque, Mapping, Optional

from ._api_types import MessageAccepted
from ._held import Held
from ._core import NOT_THE_THINGS_TOKEN, BoodskapError, Command, Commands, Item, Values, check_token, longer, messages_url, not_done, outcome, pause, post


class Listening:
    """What `on_command` returns. `stop()` stops listening."""

    def __init__(self, thing: "Thing", commands: Commands, handler: Callable[[Command], object], every: float, hold: bool = True) -> None:
        self._thing, self._commands, self._handler = thing, commands, handler
        self._every = max(0.1, every)
        self._stopped = asyncio.Event()
        loop = asyncio.get_running_loop()
        # What the held connection hands over (its thread puts it here), and None to wake the listener.
        self._rows: "asyncio.Queue[Optional[Mapping[str, Any]]]" = asyncio.Queue()

        def hand(row: Optional[Mapping[str, Any]]) -> None:
            try:
                loop.call_soon_threadsafe(self._rows.put_nowait, row)
            except RuntimeError:
                pass  # the loop is gone: nobody is listening any more

        self._held: Optional[Held] = Held(commands.socket_url, commands.token, commands.agent, thing._timeout, thing._retry, thing._max_retry, hand, lambda: hand(None)) if hold else None
        self._task: "asyncio.Task[None]" = loop.create_task(self._listen())

    def stop(self) -> "asyncio.Future[None]":
        """Stop listening. Await what it returns (not from inside the handler) to know it has: a question
        already on its way is answered, and every command that was taken is run. A command asked from now
        on waits for the next `on_command`."""
        self._stopped.set()
        self._rows.put_nowait(None)
        if self._task is asyncio.current_task():
            done: "asyncio.Future[None]" = asyncio.get_running_loop().create_future()
            done.set_result(None)
            return done
        return asyncio.shield(self._task)

    async def _listen(self) -> None:
        thing, wait = self._thing, self._every
        while not self._stopped.is_set():
            try:
                if self._held is not None and self._held.ready:
                    # Commands come by themselves; what was done is still told.
                    await asyncio.to_thread(self._commands.answer)
                else:
                    await self._round()
                wait = self._every
            except BoodskapError as never:
                # A wrong token, no such Space: this will never work, so stop asking.
                self._stopped.set()
                thing._tell(never)
                break
            except OSError:
                wait = longer(wait, thing._retry, thing._max_retry)
            await self._handed(wait)
        # Stopped: the connection says goodbye, and what it handed over before that is still run.
        if self._held is not None:
            await asyncio.to_thread(self._held.stop)
            await asyncio.sleep(0)
        await self._handed(0)
        await asyncio.to_thread(self._commands.answer)

    async def _handed(self, wait: float) -> None:
        """Do what the held connection handed over; wait up to `wait` seconds for the first."""
        try:
            row = await asyncio.wait_for(self._rows.get(), wait) if wait > 0 and not self._stopped.is_set() else self._rows.get_nowait()
            while True:
                if row is not None:
                    await self._do(row)
                    await asyncio.to_thread(self._commands.answer)
                row = self._rows.get_nowait()
        except (asyncio.TimeoutError, asyncio.QueueEmpty):
            pass

    async def _do(self, row: Mapping[str, Any]) -> None:
        command = self._commands.take(row)
        if command is None:
            return
        try:
            result = self._handler(command)
            if inspect.isawaitable(result):
                await result
        except Exception as why:
            self._thing._tell(not_done(command, why))
            return
        self._commands.done(command)

    async def _round(self) -> None:
        commands = self._commands
        # The standard library's HTTP is blocking; a thread keeps the event loop free.
        await asyncio.to_thread(commands.answer)
        # What was taken is run, also when stop() came while the question was on its way.
        for row in await asyncio.to_thread(commands.ask):
            await self._do(row)
        await asyncio.to_thread(commands.answer)


class Thing:
    def __init__(
        self,
        address: str,
        token: str,
        *,
        thing: Optional[str] = None,
        queue_size: int = 1000,
        retry: float = 1.0,
        max_retry: float = 60.0,
        timeout: float = 15.0,
        on_problem: Optional[Callable[[BoodskapError], None]] = None,
    ) -> None:
        self._url = messages_url(address, thing)
        self._token = check_token(token)
        self._address, self._as_thing = address, thing
        self._commands: Optional[Commands] = None
        self._listening: Optional[Listening] = None
        self._queue_size = max(1, queue_size)
        self._retry, self._max_retry, self._timeout = retry, max_retry, timeout
        self._on_problem = on_problem
        self._queue: Deque[Item] = deque()
        self._sending: Optional[Item] = None
        self._task: Optional["asyncio.Task[None]"] = None
        self._closed: Optional[asyncio.Event] = None
        self._idle: Optional[asyncio.Event] = None

    def send(self, values: Values) -> "Awaitable[MessageAccepted]":
        """Queue a message. Await the result to know it arrived; without awaiting it is still sent, in order."""
        loop = asyncio.get_running_loop()
        if self._closed is None:
            self._closed, self._idle = asyncio.Event(), asyncio.Event()
        future: "asyncio.Future[MessageAccepted]" = loop.create_future()
        # Not awaiting `send` must not print "exception was never retrieved"; on_problem still tells.
        future.add_done_callback(lambda done: done.cancelled() or done.exception())
        if self._closed.is_set():
            future.set_exception(BoodskapError("This client is closed."))
            return future
        try:
            self._queue.append(Item(values, future))
        except BoodskapError as nothing:
            future.set_exception(nothing)
            return future
        if len(self._queue) > self._queue_size:
            self._fail(self._queue.popleft(), BoodskapError("Dropped: too many messages were waiting to be sent."))
        assert self._idle is not None
        self._idle.clear()
        if self._task is None or self._task.done():
            self._task = loop.create_task(self._work())
        return future

    def on_command(self, handler: Callable[[Command], object], every: float = 2.0, hold: bool = True) -> Listening:
        """Do what the Space asks. `handler(command)`, a plain function or a coroutine function, is called
        for each command, in order. When it returns, the Space is told it was done. If it raises, the Space
        is not told, and `on_problem` hears why. A connection is held open, so a command arrives the moment
        it is sent; while it is away (or with `hold=False`) the Thing asks every `every` seconds. Needs the
        Thing's own token. `await listening.stop()` stops listening; so does `close()`."""
        if self._as_thing:
            raise ValueError(NOT_THE_THINGS_TOKEN)
        if self._closed is not None and self._closed.is_set():
            raise BoodskapError("This client is closed.")
        if self._listening is not None:
            self._listening.stop()  # one listener at a time: two would take each other's commands
        if self._commands is None:
            self._commands = Commands(self._address, self._token, self._timeout)
        self._listening = Listening(self, self._commands, handler, every, hold)
        return self._listening

    @property
    def pending(self) -> int:
        return len(self._queue) + (1 if self._sending else 0)

    async def flush(self) -> None:
        """Wait until everything queued is delivered or given up on."""
        if self._idle is not None and self.pending:
            await self._idle.wait()

    async def close(self) -> None:
        """Stop. Messages still waiting are refused."""
        if self._closed is None:
            self._closed, self._idle = asyncio.Event(), asyncio.Event()
        self._closed.set()
        waiting = list(self._queue)
        self._queue.clear()
        for item in waiting:
            self._fail(item, BoodskapError("This client was closed before the message was sent."))
        if self._task:
            await asyncio.wait([self._task])
        if self._listening is not None:
            self._listening.stop()
            if self._listening._task is not asyncio.current_task():
                await asyncio.wait([self._listening._task])

    async def __aenter__(self) -> "Thing":
        return self

    async def __aexit__(self, *_: object) -> None:
        await self.flush()
        await self.close()

    def _fail(self, item: Item, error: BoodskapError) -> None:
        if not item.future.done():
            item.future.set_exception(error)
        self._tell(error)

    def _tell(self, error: BoodskapError) -> None:
        if self._on_problem:
            try:
                self._on_problem(error)
            except Exception:
                pass

    async def _work(self) -> None:
        assert self._closed is not None and self._idle is not None
        wait = self._retry
        while self._queue and not self._closed.is_set():
            item = self._sending = self._queue.popleft()
            while True:
                try:
                    # The standard library's HTTP is blocking; a thread keeps the event loop free.
                    kind, value = outcome(*await asyncio.to_thread(post, self._url, self._token, item, self._timeout))
                except OSError:
                    kind, value = "retry", None
                if kind != "retry":
                    break
                try:
                    await asyncio.wait_for(self._closed.wait(), pause(wait, value, self._max_retry))
                    break  # closed while waiting
                except asyncio.TimeoutError:
                    wait = min(self._max_retry, wait * 2)
            if kind == "ok":
                if not item.future.done():
                    item.future.set_result(value)
                wait = self._retry
            elif kind == "retry":
                self._fail(item, BoodskapError("This client was closed before the message was sent."))
            else:
                self._fail(item, value)
                if kind == "quota":
                    behind = list(self._queue)
                    self._queue.clear()
                    for waiting in behind:
                        self._fail(waiting, value)
            self._sending = None
        self._idle.set()


def connect(address: str, token: str, **options: object) -> Thing:
    """Make an asyncio client from the Space address and a Thing token. Same options as :func:`boodskap.connect`."""
    return Thing(address, token, **options)  # type: ignore[arg-type]
