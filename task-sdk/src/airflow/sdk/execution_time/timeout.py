# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#   http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.
from __future__ import annotations

import os
import time

import structlog

from airflow.sdk.exceptions import AirflowTaskTimeout


class TimeoutPosix:
    """POSIX Timeout version: To be used in a ``with`` block and timeout its content."""

    def __init__(self, seconds=1, error_message="Timeout"):
        super().__init__()
        self.seconds = seconds
        self.error_message = error_message + ", PID: " + str(os.getpid())
        self.log = structlog.get_logger(logger_name="task")
        self._timeout_supported = False
        self._timed_out = False
        self._previous_handler = None
        self._previous_delay = 0.0
        self._previous_interval = 0.0
        self._started_at = 0.0

    def handle_timeout(self, signum, frame):
        """
        Only raise here.

        The handler can run while the main thread holds the log output's lock, and logging would
        deadlock. ``__exit__`` logs instead.
        """
        self._timed_out = True
        raise AirflowTaskTimeout(self.error_message)

    def __enter__(self):
        import signal

        self._timed_out = False
        try:
            # An enclosing timeout may already be armed; keep its handler and remaining time so
            # ``__exit__`` can hand them back instead of cancelling it.
            self._previous_handler = signal.signal(signal.SIGALRM, self.handle_timeout)
            # Read the clock before the timer so the remaining time is never overestimated.
            self._started_at = time.monotonic()
            self._previous_delay, self._previous_interval = signal.getitimer(signal.ITIMER_REAL)
            if self._previous_delay and self._previous_delay <= self.seconds:
                # The enclosing timeout fires first, so leave it in charge.
                signal.signal(signal.SIGALRM, self._previous_handler)
            else:
                signal.setitimer(signal.ITIMER_REAL, self.seconds)
            self._timeout_supported = True
        except (AttributeError, ValueError):
            self.log.warning(
                "TimeoutPosix requires signal.SIGALRM and the main thread. Proceeding without a timeout."
            )
        return self

    def __exit__(self, type_, value, traceback):
        if not self._timeout_supported:
            return
        import signal

        try:
            signal.setitimer(signal.ITIMER_REAL, 0)
        finally:
            try:
                self._restore_previous_timeout(signal)
            finally:
                # The alarm can still land on the line above, after the block ended.
                if self._timed_out:
                    self.log.error("Process timed out", pid=os.getpid())

    def _restore_previous_timeout(self, signal) -> None:
        """Re-arm the enclosing timeout, if any, with the time it has left."""
        if self._previous_handler is not None:
            signal.signal(signal.SIGALRM, self._previous_handler)
        if not self._previous_delay:
            return
        remaining = self._previous_delay - (time.monotonic() - self._started_at)
        # Nothing left means the enclosing timeout has already fired inside this block.
        if remaining > 0:
            signal.setitimer(signal.ITIMER_REAL, remaining, self._previous_interval)


timeout = TimeoutPosix
