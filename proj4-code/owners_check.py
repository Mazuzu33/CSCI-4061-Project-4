# SPDX-FileCopyrightText: 2026 John Kolb <jhkolb@umn.edu>
# SPDX-License-Identifier: GPL-3.0-or-later

# Test program for the choose_owners() function in coordinator.py
#
#   python3 owners_check.py part1
#   python3 owners_check.py part2
#
# No workers or coordinator need to be running.

import sys

import coordinator

# Each case is a tuple (description, holders, live_ids)
#   holders: Maps each worker's ID to the list of shard IDs that worker holds
#   live_ids: IDs of the workers that are currently live

# Cases in which every worker is live
PART1_CASES = [
    (
        "Two workers that each hold every shard",
        {1: [0, 1, 2, 3], 2: [0, 1, 2, 3]},
        {1, 2},
    ),
    (
        "Four workers, each shard held by two of them",
        {1: [0, 1, 2, 3], 2: [2, 3, 4, 5], 3: [4, 5, 6, 7], 4: [0, 1, 6, 7]},
        {1, 2, 3, 4},
    ),
    (
        "Three workers holding different numbers of shards",
        {1: [0, 1, 2, 3, 4, 5], 2: [0, 1, 2, 6, 7], 3: [3, 4, 5, 6, 7]},
        {1, 2, 3},
    ),
    (
        "Worker IDs that do not start from 1",
        {7: [0, 1, 2], 3: [1, 2, 3], 5: [0, 3]},
        {3, 5, 7},
    ),
    (
        "One worker's shards are all held by less busy workers",
        {1: [0, 1], 2: [0, 1, 2, 3], 3: [2, 3]},
        {1, 2, 3},
    ),
]

# Cases in which some workers are down
PART2_CASES = [
    (
        "One of four workers is down",
        {1: [0, 1, 2, 3], 2: [2, 3, 4, 5], 3: [4, 5, 6, 7], 4: [0, 1, 6, 7]},
        {1, 3, 4},
    ),
    (
        "Both holders of shards 2 and 3 are down",
        {1: [0, 1, 2, 3], 2: [2, 3, 4, 5], 3: [4, 5, 6, 7], 4: [0, 1, 6, 7]},
        {3, 4},
    ),
    (
        "Only one worker is live",
        {1: [0, 1, 2, 3], 2: [2, 3, 4, 5], 3: [4, 5, 6, 7], 4: [0, 1, 6, 7]},
        {2},
    ),
    (
        "A live worker holds no shards that it needs to train on",
        {1: [0, 1], 2: [0, 1, 2, 3], 3: [2, 3], 4: [4]},
        {1, 2, 3},
    ),
    (
        "No workers are live",
        {1: [0, 1], 2: [1, 2]},
        set(),
    ),
]

if __name__ == "__main__":
    if len(sys.argv) != 2 or sys.argv[1] not in ("part1", "part2"):
        print(f"Usage: python3 {sys.argv[0]} <part1|part2>")
        sys.exit(1)
    cases = PART1_CASES if sys.argv[1] == "part1" else PART2_CASES

    for description, holders, live_ids in cases:
        print(description)
        print(f"  Holders: {holders}")
        print(f"  Live workers: {sorted(live_ids)}")
        result = coordinator.choose_owners(holders, live_ids)
        if not isinstance(result, tuple) or len(result) != 2:
            print(f"  choose_owners() returned {result!r}, expected a tuple of 2 items")
            continue
        assignment, unavailable = result
        print(f"  Assignment: {assignment}")
        print(f"  Unavailable shards: {unavailable}")
