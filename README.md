# fleet

[![ci](https://github.com/edisonzhu2006/fleet/actions/workflows/ci.yml/badge.svg)](https://github.com/edisonzhu2006/fleet/actions/workflows/ci.yml)
![C++20](https://img.shields.io/badge/C%2B%2B-20-blue)
![gRPC](https://img.shields.io/badge/gRPC-Protobuf-4285F4)
![Raft](https://img.shields.io/badge/consensus-Raft-orange)

A cluster scheduler in C++20 that runs stateful jobs, built from scratch as a
side project to learn how distributed systems handle failure. A replicated control
plane places tasks on nodes by CPU and memory, preempts lower-priority work,
and when a node dies reschedules its tasks elsewhere, resuming streaming jobs
from their last checkpoint.

```
            fleetctl (CLI)
                 |  gRPC: submit / list / kill / drain
                 v
        +-------------------+      Raft log + snapshots
        |  fleetmaster x3   | ---> (survives losing any one replica)
        |  scheduler loop   |
        |  reconciler       |
        +-------------------+
          ^ gRPC heartbeats| reply: start / stop
          |   + task state v
   +-----------+  +-----------+  +-----------+
   | fleetlet  |  | fleetlet  |  | fleetlet  |   one per node
   | docker run|  | docker run|  | docker run|   (containers, cgroup limits)
   +-----------+  +-----------+  +-----------+
```

## Features

- **Scheduling.** Best-fit placement on the dominant resource, per-job quotas,
  priority preemption, and no overcommit, checked as an invariant after every
  decision.
- **Real tasks.** Agents run tasks as Docker containers with cgroup CPU and
  memory limits (OOM kills are reported), or as plain processes for tests and
  CI.
- **Failure handling.** Heartbeat failure detection, rescheduling, epoch
  fencing, graceful drain, and restart policies (never / on-failure / always)
  with capped exponential backoff, all driven by one desired-vs-reported
  reconciler.
- **Crash-safe master.** A CRC-checked write-ahead log with group commit and
  snapshots; recovery waits for agents to report before it schedules, so
  nothing starts twice.
- **Raft, written from scratch.** Three fleetmaster replicas; the Raft core is
  a pure state machine checked by a deterministic simulation over 2,500 seeds
  with message loss, reordering, partitions and crashes. Reads go through
  ReadIndex, so an isolated leader cannot answer anyone.
- **Stateful failover.** A task can name a checkpoint directory and a resume
  command; a fence file keeps two attempts of one task from running at once.

## Results

Every number comes from a script in [`bench/`](bench/) (Apple M5 Pro, Release
build). Method and caveats are in [NOTES.md](NOTES.md).

| test | result |
|---|---|
| SIGKILL an agent, 10 trials | declared dead in a median 2,771 ms; all its tasks running elsewhere in a median 3,107 ms |
| SIGKILL the master, 20 times mid-workload | no acknowledged task lost, none running twice; scheduling again a median 241 ms after the kill |
| SIGKILL the Raft leader, 20 times | new leader in a median 210 ms (max 266); 0 terms with two leaders |
| Kill nodes under 3 streamkit jobs, 10 rounds | 30 of 30 outputs identical to the oracle across 76 node kills and 90 failovers |
| WAL group commit | 1,000 placements commit in about 3 ms instead of about 3.1 s |
| Docker limits | a 0.5-core task held to 50.0% of a core; over-limit task reported as `oom` |

## Quick start

```
cmake -S . -B build -G Ninja -DCMAKE_BUILD_TYPE=Release
cmake --build build
ctest --test-dir build

bench/local_cluster.sh      # master + 3 agents, a mix of real tasks, clean teardown
```

Needs gRPC and Protocol Buffers with their CMake package files. If
`~/anaconda3` has them, the build uses it automatically; otherwise pass
`-DCMAKE_PREFIX_PATH=...`.

## Usage

### A single master

```
./build/bin/fleetmaster --listen 127.0.0.1:7070 &
./build/bin/fleetlet --name n1 --cpu 4000 --mem 4096 &
./build/bin/fleetctl submit --job hello --cpu 500 --mem 64 --count 3 -- /bin/sh -c 'echo hi'
./build/bin/fleetctl submit --job web --cpu 500 --mem 64 --restart always -- /bin/sh -c 'sleep 5'
./build/bin/fleetctl list
./build/bin/fleetctl kill --job hello
./build/bin/fleetctl drain n1     # no new tasks on n1; each of its tasks is stopped, then moved
```

CPU is in milli-CPU (1000 = one core), memory in MB. Task logs go to
`/tmp/fleet/<node>/<job>.t<task>.a<attempt>.log`.

To keep the master's state across restarts, give it a state directory:

```
./build/bin/fleetmaster --listen 127.0.0.1:7070 --state-dir /tmp/fleet/state &
```

It writes `wal` and `snapshot` there and rebuilds its state from them before
it opens the port. Agents need no change.

| flag | default | meaning |
|---|---|---|
| `--wal-sync full\|fsync\|none` | `full` | F_FULLFSYNC on macOS |
| `--wal-per-record` | off | one sync per record, for comparison |
| `--snapshot-every N` | 10000 | records between snapshots |
| `--recovery-window-ms N` | 1000 | longest wait for agents to report after a restart |

### A replicated control plane

Three replicas, each with its own state directory, and agents and fleetctl
given every address:

```
P=1=127.0.0.1:7071,2=127.0.0.1:7072,3=127.0.0.1:7073
M=127.0.0.1:7071,127.0.0.1:7072,127.0.0.1:7073
for i in 1 2 3; do ./build/bin/fleetmaster --id $i --peers $P --state-dir /tmp/fleet/r$i & done
./build/bin/fleetlet --master $M --name n1 --cpu 4000 --mem 4096 &
./build/bin/fleetctl --master $M status     # each replica's role, term, commit and applied index
./build/bin/fleetctl --master $M submit --job hello --cpu 500 --mem 64 -- /bin/sh -c 'sleep 5'
kill -USR1 <leader pid>     # cut the leader off from the other replicas; -USR2 reconnects it
```

Only the leader serves; a follower answers UNAVAILABLE with the leader's
address in the `fleet-leader` trailing metadata, and the clients follow it.
Every submission carries a random request id, so fleetctl retries it safely
across a failover: a retry of one that was committed before its reply was
lost gets the same task ids back instead of a second job.

| flag | default | meaning |
|---|---|---|
| `--election-min-ms` / `--election-max-ms` | 150 / 300 | election timeout range |
| `--raft-heartbeat-ms` | 50 | leader heartbeat interval |
| `--reply-timeout-ms` | 1000 | longest wait for a commit before replying |
| `--snapshot-every N` | 10000 | entries between log compactions |

### Failure handling

Set on the master: `--heartbeat-ms 500 --suspect-after 3 --dead-after 6
--tick-ms 100` (the defaults) and, for restart policies, `--backoff-base-ms
1000 --backoff-max-ms 60000 --backoff-reset-ms 60000`. `fleetctl list` shows
a silent node as `suspect`, then `dead`, and a task waiting out its backoff as
`backoff Ns` with its restart count.

### Stateful jobs

A stateful task names its checkpoint directory and how to resume; the resume
command is the command followed by every `--resume-arg`:

```
./build/bin/fleetctl --master $M submit --job sk --cpu 2000 --mem 512 \
    --checkpoint-dir /shared/ck-sk --resume-arg --resume -- \
    ../adstack/build/bin/streamkit --in /shared/events.ads --out /shared/out-sk.csv \
    --lateness-s 60 --ckpt-dir /shared/ck-sk --checkpoint-every-events 100000
```

The directory must be absolute, without `.` or `..`, used by one live task at
a time, and the job must have `--count 1`. The agent keeps the attempt fence
in `<checkpoint dir>.fleet-fence`, and `fleetctl list` shows the directory as
`{ckpt DIR}` before the command.

### Containers

Needs Docker (Docker Desktop or OrbStack on macOS). fleetlet checks that the
daemon answers at startup and exits if it does not.

```
./build/bin/fleetlet --name d1 --cpu 4000 --mem 4096 --runtime=docker &
./build/bin/fleetctl submit --job hog --cpu 500 --mem 32 --image busybox:1.36 -- \
    /bin/sh -c 'head -c 256m /dev/zero | tail'
./build/bin/fleetctl list          # EXIT column shows "oom"
```

Each task runs as `docker run -d --init --cpus=<milli/1000> --memory=<mb>m
--memory-swap=<mb>m <image> <cmd>`, named `fleet-<task>-<attempt>-<epoch>`.
The default image is `busybox:1.36` (`--docker-image` changes it). The
container's output is copied to the task's log file when it exits.

### Simulator

```
./build/bin/fleetsim --nodes 100 --tasks 5000 --compare --seeds 10
```

## Benchmarks

```
bench/node_failure.sh       # SIGKILL an agent 10 times: time to dead, time to running elsewhere
bench/master_failure.sh     # SIGKILL the master 20 times mid-workload: nothing lost, nothing doubled
bench/wal_commit.sh         # sync latency, group commit vs per-record sync, replay vs snapshot
bench/leader_failover.sh    # 3 replicas: SIGKILL the leader 20 times, then partition it
bench/stateful_failover.sh  # streamkit jobs: kill nodes under them, outputs identical to the oracle
bench/docker_limits.sh      # memory, CPU and start-latency checks; skips without Docker
```

## Layout

| dir | what |
|---|---|
| [`core/`](core/) | cluster model and scheduler, a pure library |
| [`master/`](master/) | fleetmaster: scheduler loop, reconciler, failure detector, WAL, gRPC server |
| [`raft/`](raft/) | Raft core, storage and transport |
| [`agent/`](agent/) | fleetlet and its Docker and process runtimes |
| [`ctl/`](ctl/) | fleetctl |
| [`proto/`](proto/) | gRPC services and Protobuf messages |
| [`sim/`](sim/) | fleetsim, a simulated cluster for placement and scale tests |
| [`bench/`](bench/) | scripts behind every number above |
| [`tests/`](tests/) | GoogleTest unit, property and integration tests |

## Status

Milestones m1 to m5 are done; m6 (scale and benchmarks) is next. Every
decision, its alternatives and its measurements are in [NOTES.md](NOTES.md).
