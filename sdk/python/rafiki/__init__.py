# SPDX-License-Identifier: Apache-2.0
"""rafiki's Python SDK: a Connect client for the rafiki control plane.

See the package docstring in rafiki/client.py and sdk/python/README.md.
"""

from ._gen import control_pb
from .client import (
    Client, RafikiMemoryReviewWarning, RafikiResumeWarning, RafikiSpawnWarning,
    Settle, SETTLED_STATES,
)
from .connect import Backoff, ConnectClient
from .errors import ClientSetupError, ConnectError

__all__ = [
    "Backoff",
    "Client",
    "ClientSetupError",
    "ConnectClient",
    "ConnectError",
    "control_pb",
    "RafikiMemoryReviewWarning",
    "RafikiSpawnWarning",
    "RafikiResumeWarning",
    "Settle",
    "SETTLED_STATES",
]

__version__ = "0.1.0"
