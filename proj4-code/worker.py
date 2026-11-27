# SPDX-FileCopyrightText: 2026 John Kolb <jhkolb@umn.edu>
# SPDX-License-Identifier: GPL-3.0-or-later

# Entry point for a federated learning worker. This file parses the worker's
# command-line arguments, sets up fault injection, and then hands control to
# code in worker_impl.py.
#
# Usage:
#   python3 worker.py <worker_id> <port> <coordinator_port> --shards <ids>
#                     [--down <R1>-<R2>] [--slow-at <R>]
#
# Example: Worker 2 listens on port 5002, registers with a coordinator on port
# 5000, and holds data shards 2, 3, 4, and 5:
#   python3 worker.py 2 5002 5000 --shards 2,3,4,5

import argparse

import faults
import worker_impl
from grpc import ServerInterceptor


def parse_shard_ids(text: str) -> list[int]:
    try:
        shard_ids = [int(token) for token in text.split(",")]
    except ValueError:
        raise argparse.ArgumentTypeError(f'Invalid shard list "{text}"')
    if len(set(shard_ids)) != len(shard_ids):
        raise argparse.ArgumentTypeError(f'Duplicate shard in list "{text}"')
    return sorted(shard_ids)


def parse_round_range(text: str) -> tuple[int, int | None]:
    try:
        return faults.parse_round_range(text)
    except ValueError as e:
        raise argparse.ArgumentTypeError(e.args[0])


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Federated learning worker")
    parser.add_argument("worker_id", type=int)
    parser.add_argument("port", type=int)
    parser.add_argument("coordinator_port", type=int)
    parser.add_argument(
        "--shards",
        type=parse_shard_ids,
        required=True,
        metavar="IDS",
        help="comma-separated IDs of the data shards this worker holds, e.g. 0,1,4,5",
    )
    parser.add_argument(
        "--down",
        type=parse_round_range,
        action="append",
        default=[],
        metavar="R1-R2",
        help="simulate an outage from round R1 up to (not including) round R2; "
        "use R1- for an outage that never ends",
    )
    parser.add_argument(
        "--slow-at",
        type=int,
        action="append",
        default=[],
        metavar="R",
        help="simulate slow training in round R",
    )
    args = parser.parse_args()

    interceptors: list[ServerInterceptor] = [
        faults.FaultInterceptor(args.down, args.slow_at)
    ]
    worker_impl.run_worker(
        args.worker_id, args.port, args.coordinator_port, args.shards, interceptors
    )
