# SPDX-License-Identifier: Apache-2.0
"""Boodskap SDK for Python.

    import boodskap
    thing = boodskap.connect(SPACE_ADDRESS, THING_TOKEN)
    thing.send({"temperature": 21.5})

For asyncio: ``boodskap.aio.connect`` and ``await thing.send(...)``.
"""
from ._api_types import MessageAccepted, Problem
from ._client import Thing, connect
from ._core import BoodskapError, Command, QuotaError

__version__ = "0.2.0"
__all__ = ["connect", "Thing", "BoodskapError", "QuotaError", "Command", "MessageAccepted", "Problem", "__version__"]
