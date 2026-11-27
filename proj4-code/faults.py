# SPDX-FileCopyrightText: 2026 John Kolb <jhkolb@umn.edu>
# SPDX-License-Identifier: GPL-3.0-or-later

# Fault injection for workers. This lets us precisely script worker failures
# for testing purposes, even though failures would be unpredictable in a
# real distributed system.
#
# Two kinds of faults are supported, selected by worker.py's command-line flags:
#
#   --down R1-R2   The worker is unreachable from round R1 up to, but not
#                  including, round R2. If R2 is omitted, the worker never
#                  recovers.
#
#   --slow-at R    The worker's training for round R takes SLOW_DELAY_SEC
#                  seconds, likely triggering a timeout in the coordinator

import threading
import time

import grpc

# How long a slow worker's training takes, in seconds
SLOW_DELAY_SEC = 3.0

# Each gRPC request is handled by one thread from start to finish, so we use
# thread-local storage to pass information from the interceptor to
# apply_training_delay() below
_thread_state = threading.local()


def parse_round_range(text: str) -> tuple[int, int | None]:
    start, end = text.split("-")
    first_round = int(start)
    end_round = int(end) if len(end) > 0 else None
    if end_round is not None and end_round <= first_round:
        raise ValueError(f'Invalid round range "{text}"')
    return first_round, end_round


class FaultInterceptor(grpc.ServerInterceptor):
    def __init__(
        self,
        down_ranges: list[tuple[int, int | None]],
        slow_rounds: list[int],
    ) -> None:
        self.down_ranges = down_ranges
        self.slow_rounds = slow_rounds

    def _is_down(self, round_num: int) -> bool:
        for first_round, end_round in self.down_ranges:
            if round_num >= first_round and (
                end_round is None or round_num < end_round
            ):
                return True
        return False

    # Called by the gRPC server for each incoming request
    def intercept_service(self, continuation, handler_call_details):
        handler = continuation(handler_call_details)
        # Method names look like "/federated.Worker/Train"
        method = handler_call_details.method.split("/")[-1]
        if handler is None or method not in ("Train", "Ping"):
            return handler

        def handle_with_faults(request, context):
            if self._is_down(request.round):
                print(
                    f"FAULT: Worker is down in round {request.round}, "
                    f"rejecting {method} request"
                )
                # Raises an exception, so nothing below this line runs
                context.abort(grpc.StatusCode.UNAVAILABLE, "Simulated worker outage")

            if method == "Train" and request.round in self.slow_rounds:
                _thread_state.delay = SLOW_DELAY_SEC
            try:
                return handler.unary_unary(request, context)  # pyright: ignore[reportOptionalCall]
            finally:
                _thread_state.delay = None

        return grpc.unary_unary_rpc_method_handler(
            handle_with_faults,
            request_deserializer=handler.request_deserializer,
            response_serializer=handler.response_serializer,
        )


# Called by fl_model.train() to simulate slow training
# Does nothing unless the current request is one that was scripted to be slow
def apply_training_delay() -> None:
    delay = getattr(_thread_state, "delay", None)
    if delay is not None:
        _thread_state.delay = None
        print(f"FAULT: Training is slow, will take {delay} seconds")
        time.sleep(delay)
