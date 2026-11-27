# SPDX-FileCopyrightText: 2026 John Kolb <jhkolb@umn.edu>
# SPDX-License-Identifier: GPL-3.0-or-later

# Test program that stands in for the coordinator so that a worker can be
# tested on its own. Run this from your project directory after starting
# up a worker
#
#   python3 worker_driver.py <coordinator_port> <worker_port> <mode>
#
# This program expects the worker to hold shards 0 and 1. So a valid
# example of running the worker and the driver is:
#
#   python3 worker.py 1 5001 5000 --shards 0,1
#   python3 worker_driver.py 5000 5001 train
#
# <mode> selects which requests are sent to the worker:
#   lifecycle   Ping requests followed by a Shutdown request
#   train       Train requests followed by a Shutdown request
#   register    Waits for the worker to register, then sends a Shutdown request

import queue
import sys
import threading
from concurrent import futures

import federated_pb2
import federated_pb2_grpc
import fl_data
import fl_model
import grpc

TIMEOUT_SEC = 5


class FakeCoordinator(federated_pb2_grpc.CoordinatorServicer):
    def __init__(self) -> None:
        self.registrations: queue.Queue = queue.Queue()

    def Register(self, request, context):
        self.registrations.put(request)
        return federated_pb2.RegisterReply()


def run_lifecycle(stub: federated_pb2_grpc.WorkerStub) -> None:
    for round_num in [1, 2]:
        stub.Ping(federated_pb2.PingRequest(round=round_num), timeout=TIMEOUT_SEC)
        print(f"Ping for round {round_num} succeeded")


def run_train(stub: federated_pb2_grpc.WorkerStub) -> None:
    test_set = fl_data.load_test_set()
    weights = fl_model.init_weights()
    # Shard IDs are deliberately out of order in the second request
    for round_num, shard_ids in [(1, [1]), (2, [1, 0])]:
        request = federated_pb2.TrainRequest(
            round=round_num, weights=weights, shard_ids=shard_ids
        )
        reply = stub.Train(request, timeout=TIMEOUT_SEC)
        weights = list(reply.weights)
        print(
            f"Train reply: round {reply.round}, {reply.num_samples} samples, "
            f"{len(weights)} weights"
        )
        if len(weights) == fl_model.NUM_WEIGHTS:
            accuracy, loss = fl_model.evaluate(weights, test_set)
            print(
                f"Model after round {round_num}: accuracy {accuracy:.4f}, loss {loss:.3f}"
            )

    # The worker does not hold shard 7, so it should reject this request
    request = federated_pb2.TrainRequest(round=3, weights=weights, shard_ids=[0, 7])
    try:
        stub.Train(request, timeout=TIMEOUT_SEC)
        print("Train request for shard 7 succeeded, but it should have failed")
    except grpc.RpcError as e:
        print(f"Train request for shard 7 failed with status {e.code().name}")


def run_register(coordinator: FakeCoordinator, worker_port: int) -> None:
    try:
        request = coordinator.registrations.get(timeout=TIMEOUT_SEC)
    except queue.Empty:
        print(f"Worker did not register within {TIMEOUT_SEC} seconds")
    else:
        port_status = "correct" if request.port == worker_port else "incorrect"
        print(
            f"Register request: worker {request.worker_id}, {port_status} port, "
            f"shards {list(request.shard_ids)}"
        )


if __name__ == "__main__":
    modes = ["lifecycle", "train", "register"]
    if len(sys.argv) != 4 or sys.argv[3] not in modes:
        print(f"Usage: python3 {sys.argv[0]} <coordinator_port> <worker_port> <mode>")
        print(f"  <mode> is one of: {', '.join(modes)}")
        sys.exit(1)
    coordinator_port = int(sys.argv[1])
    worker_port = int(sys.argv[2])
    mode = sys.argv[3]

    coordinator = FakeCoordinator()
    server = grpc.server(futures.ThreadPoolExecutor(max_workers=2))
    federated_pb2_grpc.add_CoordinatorServicer_to_server(coordinator, server)
    server.add_insecure_port(f"localhost:{coordinator_port}")
    server.start()

    with grpc.insecure_channel(f"localhost:{worker_port}") as channel:
        try:
            grpc.channel_ready_future(channel).result(timeout=TIMEOUT_SEC)
        except grpc.FutureTimeoutError:
            print(f"Could not connect to a worker on port {worker_port}")
            server.stop(grace=0)
            sys.exit(1)

        stub = federated_pb2_grpc.WorkerStub(channel)
        try:
            if mode == "lifecycle":
                run_lifecycle(stub)
            elif mode == "train":
                run_train(stub)
            else:
                run_register(coordinator, worker_port)
        except grpc.RpcError as e:
            print(f"Request failed with status {e.code().name}: {e.details()}")

        try:
            stub.Shutdown(federated_pb2.ShutdownRequest(), timeout=TIMEOUT_SEC)
            print("Shutdown succeeded")
        except grpc.RpcError as e:
            print(f"Shutdown failed with status {e.code().name}: {e.details()}")

        # The worker may still be trying to register with us. If we exited now,
        # it would wait forever for a coordinator that no longer exists. Keep
        # our server running until the worker stops its own server.
        worker_stopped = threading.Event()

        def on_state_change(state: grpc.ChannelConnectivity) -> None:
            if state != grpc.ChannelConnectivity.READY:
                worker_stopped.set()

        channel.subscribe(on_state_change)
        worker_stopped.wait(timeout=TIMEOUT_SEC)

    server.stop(grace=1).wait()
