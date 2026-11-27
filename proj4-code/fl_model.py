# SPDX-FileCopyrightText: 2026 John Kolb <jhkolb@umn.edu>
# SPDX-License-Identifier: GPL-3.0-or-later

# A small machine learning model for classifying images of handwritten digits
# You do not need to understand the math in this file to complete the project.
# You only need to know how to call these functions:
#
#   init_weights()                 Create the initial model
#   train(weights, samples)        Improve a model using training samples
#   evaluate(weights, samples)     Measure how good a model is
#   federated_average(updates)     Combine several workers' models into one
#
# A "model" is nothing more than a list of NUM_WEIGHTS floats.
#
# The model is a softmax (multinomial logistic) regression. For each of the ten
# digit classes, it holds one weight per pixel plus one bias term.

import math

import faults
from fl_data import Sample

NUM_FEATURES = 64
NUM_CLASSES = 10
NUM_WEIGHTS = NUM_CLASSES * (NUM_FEATURES + 1)

LEARNING_RATE = 0.1
LOCAL_EPOCHS = 2

# This file deliberately avoids Python's built-in sum() function. Its
# floating-point behavior differs between Python versions, and we need training
# to produce exactly the same results everywhere.


# Create the initial model, in which every weight is zero
# Returns a list of NUM_WEIGHTS floats
def init_weights() -> list[float]:
    return [0.0] * NUM_WEIGHTS


# Compute the model's predicted probability of each class for one sample
def _predict(weights: list[float], features: list[float]) -> list[float]:
    logits = []
    for c in range(NUM_CLASSES):
        base = c * (NUM_FEATURES + 1)
        z = weights[base + NUM_FEATURES]  # Bias term
        for w, x in zip(weights[base : base + NUM_FEATURES], features):
            z += w * x
        logits.append(z)

    max_logit = max(logits)
    exps = [math.exp(z - max_logit) for z in logits]
    total = 0.0
    for e in exps:
        total += e
    return [e / total for e in exps]


# Train a model on a set of samples using stochastic gradient descent
# weights: The model to start from. This list is not modified.
# samples: Training samples, as returned by fl_data.load_shards()
# Returns a new list of NUM_WEIGHTS floats: the model after training
def train(weights: list[float], samples: list[Sample]) -> list[float]:
    if len(weights) != NUM_WEIGHTS:
        raise ValueError(f"Model has {len(weights)} weights, expected {NUM_WEIGHTS}")

    # Used by the provided fault injection code to simulate a slow worker
    # This does nothing unless a worker was started with the '--slow-at' flag
    faults.apply_training_delay()

    new_weights = list(weights)
    for _ in range(LOCAL_EPOCHS):
        for features, label in samples:
            probs = _predict(new_weights, features)
            for c in range(NUM_CLASSES):
                error = probs[c] - (1.0 if c == label else 0.0)
                step = LEARNING_RATE * error
                base = c * (NUM_FEATURES + 1)
                for i, x in enumerate(features):
                    if x != 0.0:
                        new_weights[base + i] -= step * x
                new_weights[base + NUM_FEATURES] -= step
    return new_weights


# Evaluate a model on a set of samples
# weights: The model to evaluate
# samples: Samples to test the model on, as returned by fl_data.load_test_set()
# Returns a tuple (accuracy, loss)
#   accuracy: Fraction of samples the model classifies correctly, from 0.0 to 1.0
#   loss: Average cross-entropy loss. Lower is better.
def evaluate(weights: list[float], samples: list[Sample]) -> tuple[float, float]:
    if len(weights) != NUM_WEIGHTS:
        raise ValueError(f"Model has {len(weights)} weights, expected {NUM_WEIGHTS}")
    if len(samples) == 0:
        raise ValueError("Cannot evaluate a model on zero samples")

    num_correct = 0
    total_loss = 0.0
    for features, label in samples:
        probs = _predict(weights, features)
        if probs.index(max(probs)) == label:
            num_correct += 1
        total_loss -= math.log(max(probs[label], 1e-12))
    return num_correct / len(samples), total_loss / len(samples)


# Combine the models produced by several workers into one model
# updates: Dictionary mapping a worker's ID to a tuple (weights, num_samples)
#   weights: The model returned by that worker
#   num_samples: The number of samples that worker trained on
# Returns a new list of NUM_WEIGHTS floats
#
# Workers are always processed in ascending order of worker ID, so the result
# does not depend on the order in which entries were added to 'updates'.
def federated_average(updates: dict[int, tuple[list[float], int]]) -> list[float]:
    if len(updates) == 0:
        raise ValueError("Cannot average zero updates")

    total_samples = 0
    for worker_id in sorted(updates):
        worker_weights, num_samples = updates[worker_id]
        if len(worker_weights) != NUM_WEIGHTS:
            raise ValueError(
                f"Worker {worker_id}'s model has {len(worker_weights)} weights, "
                f"expected {NUM_WEIGHTS}"
            )
        if num_samples <= 0:
            raise ValueError(f"Worker {worker_id} reported {num_samples} samples")
        total_samples += num_samples

    result = [0.0] * NUM_WEIGHTS
    for worker_id in sorted(updates):
        worker_weights, num_samples = updates[worker_id]
        scale = num_samples / total_samples
        for i, w in enumerate(worker_weights):
            result[i] += scale * w
    return result
