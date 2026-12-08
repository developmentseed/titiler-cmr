"""Throwaway: time each file's GDAL open and read, for the #378 read-path probe.

Not for merging. Wraps rio-tiler's Reader so a response carries an
x-granule-timings header: one open_start/open_end/read_end triple per file read,
in milliseconds from the request's start, sorted by open_start. Also adds
x-granule-cpu: the process's CPU seconds from the first open to the last read,
and the CPU count. Keeps one list for the whole process, so it assumes one
request at a time, as on Lambda.
"""

import os
import resource
import time

from fastapi import FastAPI, Request
from rio_tiler.io.rasterio import Reader

_start = time.perf_counter()
_events: list[tuple[int, int, int]] = []
_cpu_marks: dict[str, float] = {}
_open = Reader.__attrs_post_init__
_part = Reader.part


def _ms(t: float) -> int:
    return round((t - _start) * 1000)


def _cpu() -> float:
    usage = resource.getrusage(resource.RUSAGE_SELF)
    return usage.ru_utime + usage.ru_stime


def _timed_open(self: Reader) -> None:
    if "first" not in _cpu_marks:
        _cpu_marks["first"] = _cpu()
    self._open_start = time.perf_counter()
    _open(self)
    self._open_end = time.perf_counter()


def _timed_part(self: Reader, *args, **kwargs):
    try:
        return _part(self, *args, **kwargs)
    finally:
        end = time.perf_counter()
        _cpu_marks["last"] = _cpu()
        _events.append((_ms(self._open_start), _ms(self._open_end), _ms(end)))


def install(app: FastAPI) -> None:
    """Wrap Reader's open and part, and add the header to every response."""
    Reader.__attrs_post_init__ = _timed_open
    Reader.part = _timed_part

    @app.middleware("http")
    async def granule_timings(request: Request, call_next):
        global _start
        _start = time.perf_counter()
        _events.clear()
        _cpu_marks.clear()
        response = await call_next(request)
        if _events:
            response.headers["x-granule-timings"] = ",".join(
                "/".join(map(str, e)) for e in sorted(_events)
            )
            cpu = _cpu_marks["last"] - _cpu_marks["first"]
            response.headers["x-granule-cpu"] = f"{cpu:.2f}/{os.cpu_count()}"
        return response
