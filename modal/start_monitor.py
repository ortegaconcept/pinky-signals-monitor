"""Ensure the deployed Signals monitor has exactly one active long-running call."""
from __future__ import annotations

import json
import time

import modal

APP_NAME = "pinky-signals-monitor"
FUNCTION_NAME = "monitor"
ENVIRONMENT = "main"
CHECK_INTERVAL_SECONDS = 2
EXISTING_CALL_GRACE_SECONDS = 30
START_CONFIRM_SECONDS = 45


def counts(function: modal.Function) -> tuple[int, int]:
    stats = function.get_current_stats()
    return int(stats.num_running_inputs or 0), int(stats.backlog or 0)


def main() -> None:
    function = modal.Function.from_name(
        APP_NAME,
        FUNCTION_NAME,
        environment_name=ENVIRONMENT,
    )

    # A recreate deployment retries an active monitor input on the new function
    # version. Give Modal time to reschedule that input before considering a new
    # call, so deploys do not queue duplicate all-day monitors.
    deadline = time.monotonic() + EXISTING_CALL_GRACE_SECONDS
    while time.monotonic() < deadline:
        try:
            running, backlog = counts(function)
        except Exception as exc:
            print(f"Waiting for deployed monitor stats: {type(exc).__name__}")
            time.sleep(CHECK_INTERVAL_SECONDS)
            continue
        if running or backlog:
            print(json.dumps({
                "monitor": "already-running-or-queued",
                "running_inputs": running,
                "backlog": backlog,
            }))
            return
        time.sleep(CHECK_INTERVAL_SECONDS)

    call = function.spawn()
    deadline = time.monotonic() + START_CONFIRM_SECONDS
    while time.monotonic() < deadline:
        running, backlog = counts(function)
        if running or backlog:
            print(json.dumps({
                "monitor": "started",
                "function_call_id": call.object_id,
                "running_inputs": running,
                "backlog": backlog,
            }))
            return
        time.sleep(CHECK_INTERVAL_SECONDS)

    raise RuntimeError(
        f"Monitor call {call.object_id} was submitted but is not running or queued."
    )


if __name__ == "__main__":
    main()
