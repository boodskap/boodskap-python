# SPDX-License-Identifier: Apache-2.0
"""What the sync and the asyncio client share: one HTTP try, and what its answer means."""
import json
import random
import re
import urllib.error
import urllib.request
import uuid
from collections import deque
from typing import Any, Deque, Dict, List, Mapping, Optional, Tuple, Union, cast

from ._api_types import PATHS, MessageAccepted, Problem

Values = Union[Mapping[str, Any], str, int, float]

# The one 429 that means "slow down and try again" and not "a limit of your plan is reached".
_SLOW_DOWN = "apiRequestsPerMinute"
_AGENT = "boodskap-python/0.2.0"
_SPACE = PATHS["messages"].replace("{key}", "[^/]+")[: -len("/messages")]


class BoodskapError(Exception):
    """The message was not delivered and will not be."""

    def __init__(self, message: str, status: int = 0, problem: Optional[Problem] = None) -> None:
        super().__init__(message)
        self.status = status
        self.problem = problem


class QuotaError(BoodskapError):
    """A limit of the plan is reached. Sending again does not help until it is raised or the period ends."""

    def __init__(self, problem: Problem) -> None:
        super().__init__(problem.get("detail") or "The limit %s is reached." % problem.get("meter"), 429, problem)
        #: Which limit, for example messagesPerMonth.
        self.meter: str = problem.get("meter", "")
        self.used: Optional[float] = problem.get("used")
        self.limit: Optional[float] = problem.get("limit")


def space_url(address: str) -> str:
    url = str(address).strip().rstrip("/")
    if not re.match(r"^https?://[^/]+%s$" % _SPACE, url):
        raise ValueError('"%s" is not a Space address. It looks like https://<api host>%s; copy it from your Space.' % (address, _SPACE.replace("[^/]+", "<space>")))
    return url


def messages_url(address: str, thing: Optional[str] = None) -> str:
    return space_url(address) + "/messages" + ("?thing=" + urllib.request.quote(thing, safe="") if thing else "")


def check_token(token: str) -> str:
    if not isinstance(token, str) or not token:
        raise ValueError("A token is needed: the Thing's token, from its page.")
    return token


class Item:
    """One message waiting to be sent. The key stays the same over every try, so it is never counted twice."""

    __slots__ = ("body", "content_type", "key", "future")

    def __init__(self, values: Values, future: Any) -> None:
        if isinstance(values, (str, int, float)) and not isinstance(values, bool):
            self.body = str(values).encode()
            self.content_type = "text/plain"
        else:
            self.body = json.dumps(values).encode()
            self.content_type = "application/json"
        if not self.body.strip():
            raise BoodskapError("There is nothing to send.")
        self.key = str(uuid.uuid4())
        self.future = future


def post(url: str, token: str, item: Item, timeout: float) -> Tuple[int, Mapping[str, str], bytes]:
    """One try. Raises OSError when the network is away."""
    request = urllib.request.Request(
        url,
        data=item.body,
        method="POST",
        headers={"Authorization": "Bearer " + token, "Content-Type": item.content_type, "Idempotency-Key": item.key, "User-Agent": _AGENT},
    )
    return _open(request, timeout)


def _open(request: urllib.request.Request, timeout: float) -> Tuple[int, Mapping[str, str], bytes]:
    try:
        with urllib.request.urlopen(request, timeout=timeout) as answer:
            return answer.status, dict(answer.headers.items()), answer.read()
    except urllib.error.HTTPError as refused:
        with refused:
            return refused.code, dict(refused.headers.items()), refused.read()
    except urllib.error.URLError as away:
        raise OSError(str(away.reason)) from away


Outcome = Tuple[str, Any]


def outcome(status: int, headers: Mapping[str, str], body: bytes) -> Outcome:
    """("ok", answer) | ("retry", seconds or None) | ("quota", QuotaError) | ("fail", BoodskapError)"""
    lower = {name.lower(): value for name, value in headers.items()}
    parsed: Dict[str, Any] = {}
    try:
        loaded = json.loads(body.decode() or "{}")
        if isinstance(loaded, dict):
            parsed = loaded
    except (ValueError, UnicodeDecodeError):
        pass
    if 200 <= status < 300:
        return "ok", cast(MessageAccepted, parsed)
    problem = cast(Problem, parsed) if "application/problem+json" in lower.get("content-type", "") else None
    if status == 429 and problem and problem.get("meter") and problem.get("meter") != _SLOW_DOWN:
        return "quota", QuotaError(problem)
    if status in (408, 429) or status >= 500:
        try:
            after: Optional[float] = float(lower["retry-after"])
        except (KeyError, ValueError):
            after = None
        return "retry", after if after and after > 0 else None
    message = (problem or {}).get("detail") or (problem or {}).get("title") or "The API answered %d." % status
    return "fail", BoodskapError(str(message), status, problem)


def pause(wait: float, after: Optional[float], longest: float) -> float:
    """How long to wait before the next try: what the server asked, else `wait`, a little different each time."""
    return min(longest, after if after is not None else wait * (0.75 + random.random() * 0.5))


# ---------- Commands: asked for, done in order, answered ----------

NOT_THE_THINGS_TOKEN = "on_command needs the Thing's own token, not an API key with a Thing's name."


class Command:
    """What the Space asks the Thing to do: a name, and sometimes a value (None when it is a plain press)."""

    __slots__ = ("id", "name", "value")

    def __init__(self, id: str, name: str, value: Union[bool, int, float, str, None] = None) -> None:
        self.id = id
        self.name = name
        self.value = value

    def __repr__(self) -> str:
        return "Command(id=%r, name=%r, value=%r)" % (self.id, self.name, self.value)


def not_done(command: Command, why: BaseException) -> BoodskapError:
    return BoodskapError('The command "%s" was not done: %s' % (command.name, why))


class Commands:
    """What a client remembers while it listens, and the two things it asks of the API. Both calls block."""

    def __init__(self, address: str, token: str, timeout: float) -> None:
        base = space_url(address)
        # The paths as the API documents them, after the Space address.
        under = len(PATHS["messages"]) - len("/messages")
        self._url = base + PATHS["commands"][under:]
        self._ack = base + PATHS["ack"][under:]
        self._headers = {"Authorization": "Bearer " + token, "User-Agent": _AGENT}
        self._timeout = timeout
        # Where a connection is held for commands: the Space's address, as a WebSocket.
        self.socket_url = "ws" + base[len("http"):] + "/socket"
        self.token, self.agent = token, _AGENT
        self._last: Optional[str] = None
        self._handled: Deque[str] = deque(maxlen=500)
        # Done here, but the Space may not know yet: it is told again until it does.
        self._unanswered: List[str] = []

    def ask(self) -> List[Mapping[str, Any]]:
        """The commands that wait, oldest first. BoodskapError: this will never work (a wrong token, no such
        Space). OSError: worth asking again later."""
        url = self._url + ("?after=" + urllib.request.quote(self._last, safe="") if self._last else "")
        status, headers, body = _open(urllib.request.Request(url, headers=self._headers), self._timeout)
        if status in (401, 403, 404):
            raise outcome(status, headers, body)[1]
        if not 200 <= status < 300:
            raise OSError("The API answered %d." % status)
        try:
            rows = json.loads(body.decode())["data"]
        except (ValueError, UnicodeDecodeError, KeyError, TypeError) as unreadable:
            raise OSError("The answer could not be read.") from unreadable
        return [row for row in rows if isinstance(row, dict) and isinstance(row.get("id"), str)] if isinstance(rows, list) else []

    def take(self, row: Mapping[str, Any]) -> Optional[Command]:
        """The command to do now, or None when it was already done here (the API hands one out again when
        it did not hear the answer)."""
        self._last = row["id"]
        if row["id"] in self._handled:
            return None
        self._handled.append(row["id"])
        return Command(row["id"], str(row.get("name", "")), row.get("value"))

    def done(self, command: Command) -> None:
        self._unanswered.append(command.id)

    def answer(self) -> None:
        """Tell the Space what was done. Gone or too late: nothing more to say. Anything else: say it again next round."""
        waiting, self._unanswered = self._unanswered, []
        for done in waiting:
            request = urllib.request.Request(self._ack.replace("{command}", urllib.request.quote(done, safe="")), data=b"", method="POST", headers=self._headers)
            try:
                status = _open(request, self._timeout)[0]
            except OSError:
                status = 0
            if not (200 <= status < 300 or status in (404, 409)):
                self._unanswered.append(done)


def longer(wait: float, first: float, longest: float) -> float:
    """The network is away: ask again, less often, until it is back."""
    return min(longest, max(wait, first) * 2)
