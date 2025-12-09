from __future__ import annotations
import heapq
import threading
from dataclasses import dataclass, field
from typing import Any, Callable, List, Tuple, Optional


@dataclass(order=True)
class Job:
    priority: int
    id: int = field(compare=False)
    fn: Callable[..., Any] = field(compare=False)
    args: Tuple[Any, ...] = field(default_factory=tuple, compare=False)
    kwargs: dict = field(default_factory=dict, compare=False)


class PriorityJobQueue:
    def __init__(self) -> None:
        self._cv = threading.Condition()
        self._heap: List[Job] = []
        self._next_id = 1

    def put(self, fn: Callable[..., Any], *args: Any, priority: int = 0, **kwargs: Any) -> int:
        with self._cv:
            job_id = self._next_id
            self._next_id += 1
            job = Job(priority=priority, id=job_id, fn=fn, args=args, kwargs=kwargs)
            heapq.heappush(self._heap, job)
            self._cv.notify()
            return job_id

    def get(self, timeout: Optional[float] = None) -> Job:
        with self._cv:
            if timeout is None:
                while not self._heap:
                    self._cv.wait()
            else:
                if not self._heap:
                    self._cv.wait(timeout)
                if not self._heap:
                    raise TimeoutError("No job available within timeout")
            return heapq.heappop(self._heap)

    def qsize(self) -> int:
        with self._cv:
            return len(self._heap)


class WorkerPool:
    def __init__(self, queue: PriorityJobQueue, num_workers: int = 4) -> None:
        self._queue = queue
        self._num_workers = num_workers
        self._threads: List[threading.Thread] = []
        self._stop = threading.Event()
        self._results_lock = threading.Lock()
        self._results: dict[int, Any] = {}

    def _worker_loop(self) -> None:
        while not self._stop.is_set():
            try:
                job = self._queue.get(timeout=0.1)
            except TimeoutError:
                continue
            try:
                result = job.fn(*job.args, **job.kwargs)
            except Exception as exc:
                result = exc
            with self._results_lock:
                self._results[job.id] = result

    def start(self) -> None:
        for _ in range(self._num_workers):
            t = threading.Thread(target=self._worker_loop, daemon=True)
            t.start()
            self._threads.append(t)

    def stop(self) -> None:
        self._stop.set()
        for t in self._threads:
            t.join(timeout=1.0)

    def get_result(self, job_id: int, timeout: Optional[float] = None) -> Any:
        import time

        start = time.time()
        while True:
            with self._results_lock:
                if job_id in self._results:
                    return self._results.pop(job_id)
            if timeout is not None and (time.time() - start) > timeout:
                raise TimeoutError(f"No result for job {job_id} within timeout")
            time.sleep(0.01)
