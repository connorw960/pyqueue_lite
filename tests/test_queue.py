from pyqueue_lite import PriorityJobQueue, WorkerPool


def test_priority_ordering():
    q = PriorityJobQueue()
    order = []

    def record(label):
        order.append(label)

    q.put(record, "low", priority=10)
    q.put(record, "high", priority=1)

    job1 = q.get()
    job1.fn(*job1.args, **job1.kwargs)
    job2 = q.get()
    job2.fn(*job2.args, **job2.kwargs)

    assert order == ["high", "low"]


def test_worker_pool_executes_jobs():
    q = PriorityJobQueue()
    pool = WorkerPool(q, num_workers=2)
    pool.start()

    def square(x):
        return x * x

    job_ids = [q.put(square, i, priority=i) for i in range(5)]
    results = [pool.get_result(jid, timeout=1.0) for jid in job_ids]

    assert sorted(results) == [i * i for i in range(5)]

    pool.stop()
