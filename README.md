# DAG Job Scheduler — variant 2 (YAML + Semaphore)

C++20 implementation of a DAG job scheduler. It loads a YAML graph, validates it, and executes ready jobs concurrently. Named POSIX unnamed semaphores (`sem_t`, `sem_init`, `sem_trywait`, `sem_post`) limit the number of simultaneously running jobs that use each semaphore. A global command-line limit controls all running jobs.

## Requirements (Ubuntu 24.04)

```bash
sudo apt update
sudo apt install -y build-essential cmake libyaml-cpp-dev
```

## Build

```bash
cmake -S . -B build -DCMAKE_BUILD_TYPE=Release
cmake --build build -j
```

## Run

```bash
./build/dag_scheduler examples/success.yaml
./build/dag_scheduler examples/success.yaml 2
```

The optional second argument overrides `max_parallel` from YAML.

Failure/cancellation demonstration:

```bash
./build/dag_scheduler examples/failure.yaml
```

Invalid-cycle check (must be rejected before execution):

```bash
./build/dag_scheduler tests/invalid_cycle.yaml
```

## YAML format

```yaml
max_parallel: 4
semaphores:
  io: 2
jobs:
  - id: first
    command: "echo hello"
  - id: second
    command: "sleep 1"
    depends_on: [first]
    semaphore: io
```

- `id`: unique job identifier.
- `command`: shell command executed through `/bin/bash -c`.
- `depends_on`: optional list of predecessor job IDs.
- `semaphore`: optional name declared in `semaphores`.
- `max_parallel`: maximum number of all simultaneously active jobs.
- Semaphore capacity limits concurrently active jobs carrying that semaphore name.

The graph must be acyclic, weakly connected, and have at least one start and one finish job. A job failure aborts the DAG and sends SIGTERM to active job process groups. Semaphore capacities are configured in the `semaphores` mapping; each job may reference a declared semaphore by name.

## POSIX semaphore demonstration

```bash
./build/dag_scheduler examples/semaphore_limit.yaml
```

This graph starts three independent jobs after a common preparation job. All three use a semaphore with capacity 1, so they execute one at a time even though the global parallelism limit is 3.
