# SPDX-FileCopyrightText: 2026 John Kolb <jhkolb@umn.edu>
# SPDX-License-Identifier: GPL-3.0-or-later

# Functions for loading the handwritten digit data used in this project.
#
# The data is derived from the "Optical Recognition of Handwritten Digits"
# dataset by E. Alpaydin and C. Kaynak (UCI Machine Learning Repository,
# https://doi.org/10.24432/C50P49), licensed under CC BY 4.0.
#
# Each sample is an 8x8 grayscale image of a handwritten digit. A sample is
# represented as a tuple (features, label), where 'features' is a list of 64
# floats in the range [0, 1] and 'label' is an integer in the range [0, 9].

import os.path

DATA_DIR = "test_cases/resources"
NUM_SHARDS = 8
MAX_PIXEL_VALUE = 16

Sample = tuple[list[float], int]


def _load_file(file_name: str) -> list[Sample]:
    samples = []
    with open(os.path.join(DATA_DIR, file_name)) as f:
        for line in f:
            values = line.split()
            label = int(values[0])
            features = [int(v) / MAX_PIXEL_VALUE for v in values[1:]]
            samples.append((features, label))
    return samples


# Load all of the training samples in one data shard
# shard_id: ID of the shard to load, in the range [0, NUM_SHARDS - 1]
# Returns a list of samples
def load_shard(shard_id: int) -> list[Sample]:
    if shard_id < 0 or shard_id >= NUM_SHARDS:
        raise ValueError(f"Invalid shard ID {shard_id}")
    return _load_file(f"shard_{shard_id}.txt")


# Load all of the training samples in several data shards
# shard_ids: IDs of the shards to load
# Returns a single list of samples. Shards are always loaded in ascending order
# of shard ID, regardless of the order of 'shard_ids'.
def load_shards(shard_ids: list[int]) -> list[Sample]:
    samples = []
    for shard_id in sorted(shard_ids):
        samples.extend(load_shard(shard_id))
    return samples


# Load the test set used to measure the accuracy of a model
# Returns a list of samples
def load_test_set() -> list[Sample]:
    return _load_file("test.txt")
