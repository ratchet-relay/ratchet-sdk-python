"""Trying a request again when the server did not take it.

The policy of the server's tools: the first wait is 100 ms, each next one twice as long up to 1 s,
plus up to a quarter at random. Every try and every wait fits in the request's time limit. Only an
error whose ``not_taken`` is true is tried again: a timeout, a lost connection or any other refusal
is raised at once, since its outcome is unknown or a resend cannot change it.

The waits are in Python, between calls of librr_client, so Ctrl-C stops them.
"""

from __future__ import annotations

import random
import time
from collections.abc import Callable
from typing import TypeVar

from .errors import RatchetError, RequestTimeoutError

T = TypeVar("T")

FIRST_WAIT = 0.1
MAX_WAIT = 1.0
JITTER = 0.25


def call(
    attempt: Callable[[float], T],
    *,
    limit: float,
    retry: bool,
    clock: Callable[[], float] = time.monotonic,
    sleep: Callable[[float], None] = time.sleep,
    jitter: Callable[[], float] = random.random,
) -> T:
    """Call attempt(seconds left) until it returns, within limit seconds.

    attempt raises a RatchetError for a failed try. One whose not_taken is true is tried again
    after a wait, while retry is true and the wait ends before the limit; any other is raised.
    """
    deadline = clock() + limit
    wait = FIRST_WAIT

    while True:
        left = deadline - clock()

        if left <= 0:
            raise RequestTimeoutError(f"no answer within {limit:g} s")

        try:
            return attempt(left)
        except RatchetError as e:
            if not (retry and e.not_taken):
                raise

            pause = wait * (1 + JITTER * jitter())

            if clock() + pause >= deadline:
                raise

            sleep(pause)
            wait = min(wait * 2, MAX_WAIT)
