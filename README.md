# pyqueue-lite

A minimal **priority job queue** with a multi-threaded worker pool.

- Priority-based scheduling (lower integer = higher priority)
- Thread-safe queue with condition variable
- Simple worker pool that records results or exceptions
- Pure Python, no external dependencies

## Install

```bash
python -m venv .venv
source .venv/bin/activate
pip install -e .[dev]
```

## Usage

```python
from pyqueue_lite import PriorityJobQueue, WorkerPool

q = PriorityJobQueue()
pool = WorkerPool(q, num_workers=4)
pool.start()

def square(x):
    return x * x

job_id = q.put(square, 5, priority=0)
result = pool.get_result(job_id, timeout=1.0)
print(result)  # 25

pool.stop()
```

## Run tests

```bash
pytest
```
