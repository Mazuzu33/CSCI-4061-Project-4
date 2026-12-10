# SPDX-FileCopyrightText: 2026 John Kolb <jhkolb@umn.edu>
# SPDX-License-Identifier: GPL-3.0-or-later
import threading
from concurrent import futures

import federated_pb2
import federated_pb2_grpc
import fl_data
import fl_model
import grpc

# Number of threads in the worker's gRPC server thread pool
SERVER_THREADS = 4


class WorkerServicer(federated_pb2_grpc.WorkerServicer):
    # worker_id: This worker's unique ID
    # shard_ids: IDs of the data shards this worker holds
    def __init__(
        self, worker_id: int, shard_ids: list[int], stop_event: threading.Event
    ) -> None:
        self.worker_id = worker_id
        self.shard_ids = shard_ids
        # TODO Part 1, Task 1: Add any state needed to shut this worker down
        self.stop_event = stop_event
        # TODO Part 2, Task 4: Add any state needed to train one model at a time

        self.lock = threading.Lock()

    # Train the model on the requested data shards
    def Train(
        self, request: federated_pb2.TrainRequest, context: grpc.ServicerContext
    ) -> federated_pb2.TrainReply:
        # TODO Part 1, Task 2: Complete this method
        # 1. If the request names a shard this worker does not hold, abort the
        #    request with the status code INVALID_ARGUMENT
        # 2. Load the requested shards using fl_data.load_shards()
        # 3. Print a message of the form:
        #      Round 1: Training on shards [0, 3] (200 samples)
        #    where shard IDs are listed in ascending order
        # 4. Train the model in the request using fl_model.train()
        # 5. Reply with the round number, the new model, and the number of
        #    samples used for training

        for id in request.shard_ids:
            if id not in self.shard_ids:
                context.abort(
                    grpc.StatusCode.INVALID_ARGUMENT,
                    f"Train request for shard {id} failed with status INVALID_ARGUMENT",
                )

        with self.lock():
            samples = fl_data.load_shards(request.shard_ids)
            print(
                f"Round {request.round}: Training on shards {sorted(request.shard_ids)} ({len(samples)} samples)"
            )

            trained_samples = fl_model.train(list(request.weights), samples)

            if not context.is_active():
                print(f"Round {request.round}: Deadline passed, discarding update")
                return federated_pb2.TrainReply()

        # TODO Part 2, Task 4: Extend this method
        # 1. Ensure only one thread at a time performs steps 2 through 4 above
        # 2. After training, check if the request is still active. If it is not,
        #    print a message of the form:
        #      Round 1: Deadline passed, discarding update
        #    and reply with an empty TrainReply
        return federated_pb2.TrainReply(
            round=request.round,
            weights=trained_samples,
            num_samples=len(samples),
        )

    # Let the coordinator know we are reachable
    def Ping(
        self, request: federated_pb2.PingRequest, context: grpc.ServicerContext
    ) -> federated_pb2.PingReply:
        # TODO Part 1, Task 1: Complete this method
        # Print a message of the form:
        #   Round 1: Ping received

        print(f"Round {request.round}: Ping received")

        return federated_pb2.PingReply()

    # Begin shutting down this worker
    def Shutdown(
        self, request: federated_pb2.ShutdownRequest, context: grpc.ServicerContext
    ) -> federated_pb2.ShutdownReply:
        # TODO Part 1, Task 1: Complete this method
        # You cannot stop the gRPC server from inside this method, because the
        # server still needs to deliver this method's reply. Instead, notify
        # the thread running run_worker() that it is time to stop the server.

        self.stop_event.set()

        return federated_pb2.ShutdownReply()


# Announce this worker to the coordinator
# worker_id: This worker's unique ID
# port: Port on which this worker's gRPC server is listening
# coordinator_port: Port on which the coordinator's gRPC server is listening
# shard_ids: IDs of the data shards this worker holds
def register_with_coordinator(
    worker_id: int, port: int, coordinator_port: int, shard_ids: list[int]
) -> None:
    # TODO Part 1, Task 3: Complete this function

    # Send a Register request to the coordinator. The coordinator may not have
    # started yet, so the request must wait for the coordinator to become ready
    # rather than failing immediately.
    # Create a new channel and coordinator stub to communicate with the coordinator
    with grpc.insecure_channel(f"localhost:{coordinator_port}") as channel:
        stub = federated_pb2_grpc.CoordinatorStub(channel)
        # Build a register request and send it
        register_request = federated_pb2.RegisterRequest(
            worker_id=worker_id, port=port, shard_ids=shard_ids
        )
        try:
            stub.Register(register_request, wait_for_ready=True)
        except grpc.RpcError as e:
            error_code = e.code()
            print(f"Register request failed: {error_code}")


# Run a worker until the coordinator tells it to shut down
# worker_id: This worker's unique ID
# port: Port on which this worker's gRPC server should listen
# coordinator_port: Port on which the coordinator's gRPC server is listening
# shard_ids: IDs of the data shards this worker holds
# interceptors: Interceptors to install in this worker's gRPC server
def run_worker(
    worker_id: int,
    port: int,
    coordinator_port: int,
    shard_ids: list[int],
    interceptors: list[grpc.ServerInterceptor],
) -> None:
    # TODO Part 1, Task 1: Complete this function
    # 1. Create a gRPC server with a thread pool of SERVER_THREADS threads.
    #    You must pass 'interceptors' to grpc.server().
    # 2. Add a WorkerServicer to the server
    # 3. Start the server listening on localhost at the given port
    # 4. Print a message of the form:
    #      Worker 1 started
    # 5. Wait until a Shutdown request has been received
    # 6. Stop the server, allowing a grace period of 1 second for any requests
    #    still in progress, and wait until it has fully stopped
    # 7. Print a message of the form:
    #      Worker 1 shutting down
    stop_event = threading.Event()
    server = grpc.server(
        futures.ThreadPoolExecutor(max_workers=SERVER_THREADS),
        interceptors=interceptors,
    )
    federated_pb2_grpc.add_WorkerServicer_to_server(
        WorkerServicer(worker_id, shard_ids, stop_event), server
    )
    server.add_insecure_port(f"localhost:{port}")
    server.start()
    print(f"Worker {worker_id} started")
    register_with_coordinator(worker_id, port, coordinator_port, shard_ids)
    stop_event.wait(timeout=None)
    stopped = server.stop(grace=1)
    stopped.wait()
    print(f"Worker {worker_id} shutting down")

    # TODO Part 1, Task 3: Extend this function
    # Call register_with_coordinator() between steps 4 and 5 above
