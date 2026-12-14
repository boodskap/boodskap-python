# SPDX-License-Identifier: Apache-2.0
# Generated from the API's OpenAPI document by sdks/tools/generate.mjs. Do not edit: run `pnpm sdks:generate`.
from typing import Any, List, Literal, Union

try:
    from typing import NotRequired, TypedDict
except ImportError:  # Python 3.8 to 3.10
    from typing_extensions import NotRequired, TypedDict  # type: ignore

PATHS = {
    "messages": "/v1/spaces/{key}/messages",
    "live": "/v1/spaces/{key}/live",
    "commands": "/v1/spaces/{key}/commands",
    "ack": "/v1/spaces/{key}/commands/{command}/ack"
}

MessageAcceptedSignalsItem = TypedDict("MessageAcceptedSignalsItem", {
    "name": str,
    "type": str,
})

MessageAcceptedUsage = TypedDict("MessageAcceptedUsage", {
    "used": float,
    "limit": Union[float, None],
    "warn": bool,
})

# What the API answers when it accepts a message.
MessageAccepted = TypedDict("MessageAccepted", {
    "accepted": bool,
    "thing": str,
    "signals": List[MessageAcceptedSignalsItem],
    "usage": MessageAcceptedUsage,
    # Said when the message was kept but could not be read, with what to send instead.
    "note": NotRequired[str],
    # For a CSV of many rows with a time column: how many rows were kept, each a reading at its own time.
    "readings": NotRequired[float],
})

# An error from the API (RFC 9457 problem details).
Problem = TypedDict("Problem", {
    "type": str,
    "title": str,
    "status": int,
    "detail": NotRequired[str],
    "requestId": NotRequired[str],
    # On 429: which limit was reached. apiRequestsPerMinute means slow down and try again; any other is a plan limit, and trying again does not help until it is raised or the period ends.
    "meter": NotRequired[str],
    # On 429 for a plan limit: how much is used.
    "used": NotRequired[float],
    # On 429: the limit.
    "limit": NotRequired[Union[float, None]],
})

# Query of POST /v1/spaces/{key}/messages.
SendQuery = TypedDict("SendQuery", {
    # Which Thing is sending. Default: the X-Thing header, or "default".
    "thing": NotRequired[str],
})

# Query of GET /v1/spaces/{key}/live.
LiveQuery = TypedDict("LiveQuery", {
    # Only this Thing.
    "thing": NotRequired[str],
    # Only values of this Signal.
    "signal": NotRequired[str],
    # true: also every whole message, as sent. Needs messages:read.
    "messages": NotRequired[Literal["true", "false"]],
    # An event id. Everything after it is sent first, up to five minutes back. The Last-Event-ID header does the same.
    "since": NotRequired[str],
})
