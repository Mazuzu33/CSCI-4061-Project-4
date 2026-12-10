# SPDX-FileCopyrightText: 2026 John Kolb <jhkolb@umn.edu>
# SPDX-License-Identifier: GPL-3.0-or-later
import dataclasses
import math
import sys
import threading
from concurrent import futures

import federated_pb2
import federated_pb2_grpc
import fl_data
import fl_model
import grpc

# Number of threads in the coordinator's gRPC server thread pool
SERVER_THREADS = 4
# Maximum time to wait for a worker to reply to a Train request, in seconds
TRAIN_TIMEOUT_SEC = 2.0
# Maximum time to wait for a worker to reply to a Ping request, in seconds
PING_TIMEOUT_SEC = 1.0
# Maximum time to wait for a worker to reply to a Shutdown request, in seconds
SHUTDOWN_TIMEOUT_SEC = 1.0


# Everything the coordinator knows about one worker
@dataclasses.dataclass
class WorkerInfo:
    worker_id: int
    # IDs of the data shards this worker holds, in ascending order
    shard_ids: list[int]
    # Used to send requests to this worker
    channel: grpc.Channel
    stub: federated_pb2_grpc.WorkerStub
    # False if we believe this worker has failed (used in Part 2 only)
    is_live: bool = True


class CoordinatorServicer(federated_pb2_grpc.CoordinatorServicer):
    def __init__(self) -> None:
        # Maps worker ID to WorkerInfo for each registered worker
        self.workers: dict[int, WorkerInfo] = {}
        # TODO Part 1, Task 4: Add any state needed to protect 'self.workers'
        # and to wait for workers to register
        self.not_enough_workers = threading.Condition()

    # Record the existence of a new worker
    def Register(
        self, request: federated_pb2.RegisterRequest, context: grpc.ServicerContext
    ) -> federated_pb2.RegisterReply:
        # TODO Part 1, Task 4: Complete this method
        # Create a channel and stub for sending requests to the new worker, and
        # add a WorkerInfo object to 'self.workers'. Remember that this method
        # may be called by several server threads at the same time.
        # Create a channel and a worker stub
        channel = grpc.insecure_channel(f"localhost:{request.port}")
        stub = federated_pb2_grpc.WorkerStub(channel)
        # Create a worker info object to store the worker's information
        worker_info = WorkerInfo(request.worker_id, request.shard_ids, channel, stub)
        # Acquire the lock, add the worker info object to the dictionary of workers, and notify the variable
        with self.not_enough_workers:
            self.workers[request.worker_id] = worker_info
            self.not_enough_workers.notify()
        # Return a register reply
        return federated_pb2.RegisterReply()

    # Block until at least 'num_workers' workers have registered
    # Returns a list of WorkerInfo objects in ascending order of worker ID
    def wait_for_workers(self, num_workers: int) -> list[WorkerInfo]:
        # TODO Part 1, Task 4: Complete this method
        # Do not use a loop that repeatedly checks the number of workers
        # without blocking (busy waiting)
        # Acquire the lock
        with self.not_enough_workers:
            # Wait if there are not enough workers yet
            while len(self.workers) < num_workers:
                self.not_enough_workers.wait()
            # Create a sorted list of worker info objects by key
            values = [self.workers[i] for i in sorted(self.workers)]
        return values


# Decide which worker will train on each data shard in one round
# holders: Maps each worker's ID to the list of shard IDs that worker holds
# live_ids: IDs of the workers that are currently live
# Returns a tuple (assignment, unavailable)
#   assignment: Maps the ID of each live worker to the list of shard IDs it
#       should train on (possibly empty), in ascending order
#   unavailable: List of the IDs of shards with no live holder, in ascending
#       order
def choose_owners(
    holders: dict[int, list[int]], live_ids: set[int]
) -> tuple[dict[int, list[int]], list[int]]:
    # TODO Part 1, Task 5: Complete this function
    # Consider each shard in ascending order of shard ID. Assign the shard to
    # the worker holding it that has been assigned the fewest shards so far. If
    # there is a tie, choose the worker with the lowest ID.

    # List containing all shards
    all_shards = []

    # Gets all possible shards to train on
    for worker_shards in holders.values():
        for shard in worker_shards:
            if shard not in all_shards:
                all_shards.append(shard)

    # Sorts shards ids in ascending order
    all_shards.sort()
    # Sorts worker ids in ascending order
    sorted_live_ids = sorted(live_ids)
    # Dictionary storing worker ids mapped to their list of assigned shards
    assignment = {}
    # List storing unavailable shards
    unavailable = []

    # Gives each worker_id a blank list of shards to start
    for id in sorted_live_ids:
        assignment[id] = []

    # For every shard
    for shard in all_shards:
        min_shards_assigned = -1
        worker_assignment = -1
        # Checking live worker ids in ascending order
        for id in sorted_live_ids:
            # If the shard is contained by the worker and the it has lower shards assigned, then set the shard to be assigned to it
            if shard in holders[id] and (
                min_shards_assigned > len(assignment[id]) or min_shards_assigned == -1
            ):
                min_shards_assigned = len(assignment[id])
                worker_assignment = id

        if worker_assignment == -1:
            unavailable.append(shard)
        else:
            assignment[worker_assignment].append(shard)

    # TODO Part 2, Task 3: Extend this function
    # A shard may only be assigned to a live worker. Shards with no live holder
    # are unavailable.
    return assignment, unavailable


# Check if any workers believed to have failed are reachable again
# round_num: The current round of training
# workers: All registered workers, in ascending order of worker ID
def ping_down_workers(round_num: int, workers: list[WorkerInfo]) -> None:
    # TODO Part 2, Task 5: Complete this function
    # 1. Send a Ping request to every worker that is not live. Start all of
    #    the requests before waiting for any of their results, and use a
    #    timeout of PING_TIMEOUT_SEC.
    # 2. Collect results in ascending order of worker ID. If a worker replies,
    #    mark it as live and print a message of the form:
    #      Round 4: Worker 2 is back up
    # Maps worker ids to WorkerInfo objects
    worker_infos = {}
    # Maps worker ids to ping calls
    ping_calls = {}
    # Fill in worker_infos
    for worker in workers:
        worker_infos[worker.worker_id] = worker
    # Send a ping request to every worker that is not live
    for worker in workers:
        if worker.is_live == False:
            request = federated_pb2.PingRequest(round=round_num)
            call = worker.stub.Ping.future(request, timeout=PING_TIMEOUT_SEC)
            ping_calls[worker.worker_id] = call
    # For workers that responded, set them to live again and print out an appropriate message
    for worker_id, ping_call in ping_calls.items():
        try:
            reply = ping_call.result()
            worker_infos[worker_id].is_live = True
            print(f"Round {round_num}: Worker {worker_id} is back up")
        except grpc.RpcError:
            pass


# Run one round of federated learning
# round_num: The current round of training
# workers: All registered workers, in ascending order of worker ID
# weights: The current model
# test_set: Samples used to evaluate the new model
# Returns the model to use in the next round
def run_round(
    round_num: int,
    workers: list[WorkerInfo],
    weights: list[float],
    test_set: list[fl_data.Sample],
) -> list[float]:
    # TODO Part 1, Task 6: Complete this function
    # 1. Call choose_owners() and print a message of the form:
    #      Round 1: Assignment {1: [0, 3], 2: [2, 5], 3: [4, 6], 4: [1, 7]}
    # 2. Send a Train request to every worker assigned at least one shard.
    #    Start all of the requests before waiting for any of their results.
    # 3. Collect results in ascending order of worker ID
    # 4. Combine the workers' models using fl_model.federated_average()
    # 5. Evaluate the new model using fl_model.evaluate() and print a message
    #    of the form:
    #      Round 1: 4 updates, accuracy 0.7367, loss 1.140
    # 6. Return the new model
    # Calculates the quorum
    quorum = math.ceil(len(workers) / 2)
    # Maps worker ids to WorkerInfo objects
    worker_infos = {}
    # Maps worker ids to the list of shard ids it holds
    holders = {}
    # Holds live worker ids
    live_ids = set()
    # Maps worker ids to Train calls
    train_calls = {}
    # Maps worker ids to Train replies
    replies = {}
    # Map worker ids to their model updates
    updates = {}
    # Fill in worker_infos while constructing arguments for choose_owners and calling it
    for worker in workers:
        worker_infos[worker.worker_id] = worker
        holders[worker.worker_id] = worker.shard_ids
        if worker.is_live:
            live_ids.add(worker.worker_id)
    assignment, unavailable = choose_owners(holders, live_ids)
    # Send a train request to every worker that has at least one shard assigned and store that call
    print(f"Round {round_num}: Assignment {assignment}")
    if len(unavailable) > 0:
        print(f"Round {round_num}: Shards {unavailable} are unavailable")
    for worker_id, shards_assigned in assignment.items():
        if len(shards_assigned) > 0:
            request = federated_pb2.TrainRequest(
                round=round_num, weights=weights, shard_ids=shards_assigned
            )
            call = worker_infos[worker_id].stub.Train.future(
                request, timeout=TRAIN_TIMEOUT_SEC
            )
        train_calls[worker_id] = call
    # Get the reply to every call in ascending order of worker id
    train_calls = dict(sorted(train_calls.items()))
    num_replies = 0
    for worker_id, call in train_calls.items():
        # Store the reply in replies
        try:
            reply = call.result()
            replies[worker_id] = reply
            num_replies += 1
        # Check if an exception happens
        except grpc.RpcError as e:
            error_code = e.code()
            if error_code == grpc.StatusCode.DEADLINE_EXCEEDED:
                print(f"Round {round_num}: Worker {worker_id} timed out")
            else:
                worker_infos[worker_id].is_live = False
                print(f"Round {round_num}: Worker {worker_id} is down")
    # Check if we got the minimum number of replies
    if num_replies < quorum:
        print(
            f"Round {round_num}: Skipped, received {num_replies} of the {quorum} updates required"
        )
        return weights
    # Store every update
    for worker_id, reply in replies.items():
        updates[worker_id] = (reply.weights, reply.num_samples)
    # Combine the workers models
    new_model = fl_model.federated_average(
        updates,
    )
    # Evaluate the new model
    accuracy, loss = fl_model.evaluate(new_model, test_set)
    print(
        f"Round {round_num}: {len(updates)} updates, accuracy {accuracy:.4f}, loss {loss:.3f}"
    )
    return new_model

    # TODO Part 2, Task 1: Extend this function
    # Use a timeout of TRAIN_TIMEOUT_SEC for each Train request and handle
    # requests that fail:
    #   - If the request timed out (DEADLINE_EXCEEDED), print a message of the
    #     form:
    #       Round 3: Worker 3 timed out
    #   - If it failed for any other reason, mark the worker as not live and
    #     print a message of the form:
    #       Round 3: Worker 2 is down

    # TODO Part 2, Task 2: Extend this function
    # If fewer than a quorum of updates were received, print a message of the
    # form:
    #   Round 3: Skipped, received 1 of the 2 updates required
    # and return the original model

    # TODO Part 2, Task 3: Extend this function
    # Only live workers may be assigned shards. If any shards are unavailable,
    # print a message of the following form after the "Assignment" message:
    #   Round 5: Shards [2, 3] are unavailable


# Tell every worker to exit
# workers: All registered workers, in ascending order of worker ID
def shutdown_workers(workers: list[WorkerInfo]) -> None:
    # TODO Part 1, Task 4: Complete this function
    # Send a Shutdown request to each worker, then close its channel
    for worker_info in workers:
        try:
            worker_info.stub.Shutdown(
                federated_pb2.ShutdownRequest(), timeout=SHUTDOWN_TIMEOUT_SEC
            )
            worker_info.channel.close()
        # Ignore any errors
        except grpc.RpcError:
            pass
    # TODO Part 2, Task 1: Extend this function
    # Send a Shutdown request to every worker, even those that are not live,
    # using a timeout of SHUTDOWN_TIMEOUT_SEC. Ignore any errors.


if __name__ == "__main__":
    if len(sys.argv) != 4:
        print(f"Usage: python3 {sys.argv[0]} <port> <num_workers> <num_rounds>")
        sys.exit(1)
    port = int(sys.argv[1])
    num_workers = int(sys.argv[2])
    num_rounds = int(sys.argv[3])

    # TODO Part 1, Task 4: Start the coordinator and wait for workers
    # 1. Create a gRPC server with a thread pool of SERVER_THREADS threads,
    #    add a CoordinatorServicer to it, and start it listening on localhost
    #    at the given port
    # 2. Print a message of the form:
    #      Coordinator started, waiting for 4 workers
    # 3. Wait for 'num_workers' workers to register
    # 4. For each worker, in ascending order of worker ID, print a message of
    #    the form:
    #      Worker 1 registered with shards [0, 1, 2, 3]
    server = grpc.server(futures.ThreadPoolExecutor(max_workers=SERVER_THREADS))
    servicer = CoordinatorServicer()
    federated_pb2_grpc.add_CoordinatorServicer_to_server(servicer, server)
    server.add_insecure_port(f"localhost:{port}")
    server.start()
    print(f"Coordinator started, waiting for {num_workers} workers")
    worker_infos = servicer.wait_for_workers(num_workers)
    for worker_info in worker_infos:
        print(
            f"Worker {worker_info.worker_id} registered with shards {worker_info.shard_ids}"
        )

    # TODO Part 1, Task 6: Run 'num_rounds' rounds of training
    # Start from the model returned by fl_model.init_weights()
    # Use fl_data.load_test_set() to load the test data for evaluation
    # Rounds are numbered starting from 1.
    # Load initial model and test set
    model = fl_model.init_weights()
    test_set = fl_data.load_test_set()
    # Run rounds
    for i in range(num_rounds):
        ping_down_workers(i + 1, worker_infos)
        model = run_round(i + 1, worker_infos, model, test_set)

    # TODO Part 2, Task 5: Call ping_down_workers() at the start of each round

    # TODO Part 1, Task 4: Shut down
    # 1. Shut down all workers
    # 2. Stop the coordinator's server, allowing a grace period of 1 second,
    #    and wait until it has fully stopped
    # 3. Print the message:
    #      Coordinator shutting down
    shutdown_workers(worker_infos)
    stopped = server.stop(grace=1)
    stopped.wait()
    print("Coordinator shutting down")
