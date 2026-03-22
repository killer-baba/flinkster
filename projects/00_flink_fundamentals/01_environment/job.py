from pyflink.datastream import StreamExecutionEnvironment

def main():
    # ── Get the execution environment ─────────────────────────────
    # This is always your first line in any Flink program.
    # In local mode it spins up a mini cluster inside the JVM.
    # In our Docker setup it connects to the real cluster.
    env = StreamExecutionEnvironment.get_execution_environment()

    # ── Parallelism ────────────────────────────────────────────────
    # Parallelism = how many parallel instances of each operator run.
    # Setting it to 1 means everything runs sequentially — good for learning.
    # In production you'd match this to your number of task slots (4 in our case).
    env.set_parallelism(1)

    # ── Inspect the environment ────────────────────────────────────
    print(f"Parallelism     : {env.get_parallelism()}")
    print(f"Max Parallelism : {env.get_max_parallelism()}")

    # ── Create a simple stream from a static list ──────────────────
    # from_collection() is the simplest possible source.
    # In real pipelines this would be Kafka, a file, a database etc.
    # Think of it as "here is your data, pretend it's a stream".
    ds = env.from_collection([1, 2, 3, 4, 5])

    # ── Print the stream ───────────────────────────────────────────
    # This adds a Print sink to the job graph.
    # Still nothing has run yet — we've only described WHAT to do.
    ds.print()

    # ── THIS is when Flink actually runs ──────────────────────────
    # execute() submits the job graph to the cluster.
    # Everything above was just building the blueprint.
    result = env.execute("01 — Execution Environment")
    print(f"\nJob finished. Runtime: {result.get_net_runtime()} ms")

if __name__ == "__main__":
    main()


'''## Before you run it — understand this diagram

Your Python code          Flink internally
─────────────────         ─────────────────────────────────
env = ...                 Creates execution context
ds = from_collection()    Adds Source node to DAG
ds.print()                Adds Sink node to DAG
env.execute()   ───────▶  Compiles DAG → submits to JobManager
                          JobManager distributes to TaskManagers
                          TaskManagers execute the actual work
                          Results flow back to you after completion'''