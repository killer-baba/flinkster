# Step 01 — Execution Environment

## Core Concept

The `StreamExecutionEnvironment` is the **entry point and brain of every Flink program**. Nothing in Flink runs without it. Think of it as the conductor of an orchestra — it doesn't play any instrument itself but coordinates everything.

---

## What It Does

| Responsibility | Details |
|---|---|
| **Configuration** | Sets parallelism, checkpointing, restart strategies |
| **DAG Builder** | Collects all your transformations into a job graph |
| **Job Submitter** | On `execute()`, compiles and submits the DAG to the cluster |

---

## The Most Important Mental Model

```
Your Python code is a BLUEPRINT, not direct execution.

env.from_collection(...)   →  adds Source node to DAG
ds.map(...)                →  adds Map node to DAG
ds.filter(...)             →  adds Filter node to DAG
ds.print()                 →  adds Sink node to DAG
env.execute()              →  NOW Flink compiles + runs the DAG
```

This is called **lazy evaluation**. Nothing actually processes data until `execute()` is called. Flink uses this window of time to:
- Fuse operators together (operator chaining) to reduce overhead
- Optimize data shuffling between nodes
- Decide which tasks run on which TaskManager slots

---

## Parallelism

Parallelism is the number of **parallel instances** of each operator running simultaneously.

```
parallelism = 1   →  one thread handles all records sequentially
parallelism = 4   →  four threads each handle a quarter of the records
```

```
Stream: [1, 2, 3, 4, 5, 6, 7, 8]

parallelism=1:              parallelism=4:
┌─────────────┐             ┌──────┐ ┌──────┐ ┌──────┐ ┌──────┐
│  Thread 1   │             │  T1  │ │  T2  │ │  T3  │ │  T4  │
│ 1,2,3,4,    │             │ 1,2  │ │ 3,4  │ │  5,6 │ │  7,8 │
│ 5,6,7,8     │             └──────┘ └──────┘ └──────┘ └──────┘
└─────────────┘             output order is NOT guaranteed
output is always ordered
```

**Rule of thumb:** Use parallelism=1 while learning (predictable output). Use parallelism matching your Kafka partitions in production.

---

## Max Parallelism = -1

When you see `-1` it means "not explicitly set". Flink will decide at runtime — defaults to 128 in cluster mode. This is the **upper ceiling** for how much you can scale up without restarting the job.

---

## execute() blocks

`env.execute()` is a **blocking call** — your Python script waits here until the job finishes. For bounded sources (like `from_collection`) the job finishes when all records are processed. For unbounded sources (like Kafka) it runs forever until you cancel it.

```python
result = env.execute("my job")
# This line only runs AFTER the job completes
print(result.get_net_runtime())
```

---

## What happens if you call execute() twice?

```python
env.execute("job 1")   # blocks until job 1 finishes
env.execute("job 2")   # never reached for infinite streams
                       # reached only if job 1 was bounded
```

For infinite streams, the second `execute()` is unreachable. For two truly independent jobs, use two separate scripts.

---

## Key Takeaways

- Always the first thing you create in any Flink program
- Builds a DAG lazily — no data flows until `execute()`
- Parallelism controls how many threads process your stream in parallel
- `execute()` is blocking — it submits the job and waits for completion

---

## Output from this step

```
Parallelism     : 1
Max Parallelism : -1
1
2
3
4
5
Job finished. Runtime: ~2500 ms
```

Most of that runtime is JVM startup. Real streaming jobs run for hours/days.