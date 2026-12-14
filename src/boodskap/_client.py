# SPDX-License-Identifier: Apache-2.0
"""The sync client: `send` returns at once, a background thread delivers in order."""
import atexit
import queue
import threading
from collections import deque
from concurrent.futures import Future
from typing import Any, Callable, Deque, Mapping, Optional

from ._api_types import MessageAccepted
from ._held import Held
from ._core import NOT_THE_THINGS_TOKEN, BoodskapError, Command, Commands, Item, Values, check_token, longer, messages_url, not_done, outcome, pause, post


class Listening:
    """What `on_command` returns. `stop()` stops listening."""

    def __init__(self, thing: "Thing", commands: Commands, handler: Callable[[Command], object], every: float, hold: bool = True) -> None:
        self._thing, self._commands, self._handler = thing, commands, handler
        self._every = max(0.1, every)
        self._stopped = threading.Event()
        # What the held connection hands over, and None to wake the listener (ask now, or stop).
        self._rows: "queue.Queue[Optional[Mapping[str, Any]]]" = queue.Queue()
        self._held: Optional[Held] = (
            Held(commands.socket_url, commands.token, commands.agent, thing._timeout, thing._retry, thing._max_retry, self._rows.put, lambda: self._rows.put(None)) if hold else None
        )
        self._thread = threading.Thread(target=self._listen, name="boodskap-commands", daemon=True)
        self._thread.start()

    def stop(self) -> None:
        """Stop listening, and return when it has: a question already on its way is answered, and every
        command that was taken is run, never taken and then forgotten. A command asked from now on waits
        for the next `on_command`."""
        self._stopped.set()
        if self._held is not None:
            self._held.stop()
        self._rows.put(None)
        if self._thread is not threading.current_thread():
            self._thread.join(self._thing._timeout * 2 + 3)

    def _listen(self) -> None:
        thing, wait = self._thing, self._every
        while not self._stopped.is_set():
            try:
                if self._held is not None and self._held.ready:
                    # Commands come by themselves; what was done is still told.
                    self._commands.answer()
                else:
                    self._round()
                wait = self._every
            except BoodskapError as never:
                # A wrong token, no such Space: this will never work, so stop asking.
                self._stopped.set()
                thing._tell(never)
                break
            except OSError:
                wait = longer(wait, thing._retry, thing._max_retry)
            self._handed(wait)
        # Stopped: what the connection handed over before it said goodbye is still run.
        if self._held is not None:
            self._held.stop()
        self._handed(0)
        self._commands.answer()

    def _handed(self, wait: float) -> None:
        """Do what the held connection handed over; wait up to `wait` seconds for the first."""
        try:
            row = self._rows.get(timeout=wait) if wait > 0 and not self._stopped.is_set() else self._rows.get_nowait()
            while True:
                if row is not None:
                    self._do(row)
                    self._commands.answer()
                row = self._rows.get_nowait()
        except queue.Empty:
            pass

    def _do(self, row: Mapping[str, Any]) -> None:
        command = self._commands.take(row)
        if command is None:
            return
        try:
            self._handler(command)
        except Exception as why:
            self._thing._tell(not_done(command, why))
            return
        self._commands.done(command)

    def _round(self) -> None:
        commands = self._commands
        commands.answer()
        # What was taken is run, also when stop() came while the question was on its way.
        for row in commands.ask():
            self._do(row)
        commands.answer()


class Thing:
    """Make one with :func:`boodskap.connect`."""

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
        self._lock = threading.Condition()
        self._closed = False
        self._sending: Optional[Item] = None
        self._worker: Optional[threading.Thread] = None
        # A short program that ends right after `send` still delivers what it queued.
        atexit.register(self._at_exit)

    def send(self, values: Values) -> "Future[MessageAccepted]":
        """Queue a message and return at once. `.result()` waits for the API's answer, or raises why it was not taken."""
        future: "Future[MessageAccepted]" = Future()
        with self._lock:
            if self._closed:
                future.set_exception(BoodskapError("This client is closed."))
                return future
            try:
                self._queue.append(Item(values, future))
            except BoodskapError as nothing:
                future.set_exception(nothing)
                return future
            dropped = self._queue.popleft() if len(self._queue) > self._queue_size else None
            if self._worker is None or not self._worker.is_alive():
                self._worker = threading.Thread(target=self._work, name="boodskap-send", daemon=True)
                self._worker.start()
            self._lock.notify_all()
        if dropped is not None:
            self._fail(dropped, BoodskapError("Dropped: too many messages were waiting to be sent."))
        return future

    def on_command(self, handler: Callable[[Command], object], every: float = 2.0, hold: bool = True) -> Listening:
        """Do what the Space asks. `handler(command)` is called for each command, in order: `command.name`,
        and `command.value` (None for a plain press). When it returns, the Space is told it was done. If it
        raises, the Space is not told, and `on_problem` hears why. A connection is held open, so a command
        arrives the moment it is sent; while it is away (or with `hold=False`) the Thing asks every `every`
        seconds. Needs the Thing's own token. `.stop()` on what it returns stops listening; so does `close()`."""
        if self._as_thing:
            raise ValueError(NOT_THE_THINGS_TOKEN)
        with self._lock:
            if self._closed:
                raise BoodskapError("This client is closed.")
        if self._listening is not None:
            self._listening.stop()  # one listener at a time: two would take each other's commands
        if self._commands is None:
            self._commands = Commands(self._address, self._token, self._timeout)
        self._listening = Listening(self, self._commands, handler, every, hold)
        return self._listening

    @property
    def pending(self) -> int:
        """How many messages wait to be delivered."""
        with self._lock:
            return len(self._queue) + (1 if self._sending else 0)

    def flush(self, timeout: Optional[float] = None) -> bool:
        """Wait until everything queued is delivered or given up on. False when `timeout` seconds were not enough."""
        with self._lock:
            return self._lock.wait_for(lambda: not self._queue and self._sending is None, timeout)

    def close(self) -> None:
        """Stop. Messages still waiting are refused."""
        with self._lock:
            self._closed = True
            waiting = list(self._queue)
            self._queue.clear()
            self._lock.notify_all()
        for item in waiting:
            self._fail(item, BoodskapError("This client was closed before the message was sent."))
        if self._listening is not None:
            self._listening.stop()

    def __enter__(self) -> "Thing":
        return self

    def __exit__(self, *_: object) -> None:
        self.flush()
        self.close()

    def _at_exit(self) -> None:
        if not self._closed:
            self.flush(timeout=10)

    def _fail(self, item: Item, error: BoodskapError) -> None:
        if not item.future.done():
            item.future.set_exception(error)
        self._tell(error)

    def _tell(self, error: BoodskapError) -> None:
        if self._on_problem:
            try:
                self._on_problem(error)
            except Exception:  # a broken callback must not stop the queue or the listening
                pass

    def _work(self) -> None:
        wait = self._retry
        while True:
            with self._lock:
                if self._closed or not self._queue:
                    self._sending = None
                    self._lock.notify_all()
                    return
                item = self._sending = self._queue.popleft()
            while True:
                try:
                    kind, value = outcome(*post(self._url, self._token, item, self._timeout))
                except OSError:
                    kind, value = "retry", None
                if kind != "retry":
                    break
                with self._lock:
                    # Sleep, but wake at once when the client is closed.
                    if self._lock.wait_for(lambda: self._closed, pause(wait, value, self._max_retry)):
                        break
                wait = min(self._max_retry, wait * 2)
            behind = []
            if kind == "ok":
                item.future.set_result(value)
                wait = self._retry
            elif kind == "retry":  # closed while waiting
                self._fail(item, BoodskapError("This client was closed before the message was sent."))
            else:
                self._fail(item, value)
                if kind == "quota":
                    # Over quota: the ones behind it would be refused too. They are not even tried.
                    with self._lock:
                        behind = list(self._queue)
                        self._queue.clear()
            for waiting in behind:
                self._fail(waiting, value)
            with self._lock:
                self._sending = None
                self._lock.notify_all()


def connect(address: str, token: str, **options: object) -> Thing:
    """Make a client from the Space address and a Thing token.

    Options: thing (send as this Thing; API keys only), queue_size (1000), retry (first wait, 1 second),
    max_retry (60 seconds), timeout (15 seconds a try), on_problem (called for every message not delivered
    and every command not done).
    """
    return Thing(address, token, **options)  # type: ignore[arg-type]
