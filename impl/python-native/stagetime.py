"""Stage timing (attribution) shared by the Python rows. Monotonic clock at stage boundaries only.
Parallel hour workers report summed worker seconds (they overlap in wall time); gold/commit are wall seconds of the main process.
Disabled with BENCH_STAGE_TIMING=0."""
import os, time

ENABLED = os.environ.get("BENCH_STAGE_TIMING", "1") != "0"
KEYS = ("read_gunzip_s", "parse_s", "transform_validate_s", "write_parquet_s")


def new():
    return {k: 0.0 for k in KEYS}


class Clock:
    """usage: c = Clock(); ... ; acc[key] += c.lap()"""
    __slots__ = ("t",)

    def __init__(self):
        self.t = time.perf_counter()

    def lap(self):
        n = time.perf_counter(); d = n - self.t; self.t = n
        return d


class Lines:
    """Incremental gzip line reader that yields chunks of complete lines (about 1 MiB each), so the clock is read
    once per chunk instead of once per line. Semantics equal to iterating gzip lines."""
    def __init__(self, f, chunk=1 << 20):
        self.f, self.chunk, self.buf = f, chunk, b""
        self.eof = False

    def next_chunk(self):
        parts = []
        size = 0
        while size < self.chunk:
            b = self.f.read(self.chunk)
            if not b:
                self.eof = True
                break
            parts.append(b); size += len(b)
        data = self.buf + b"".join(parts)
        if self.eof:
            self.buf = b""
            lines = data.split(b"\n")
            if lines and lines[-1] == b"":
                lines.pop()
            return lines
        cut = data.rfind(b"\n")
        if cut < 0:
            self.buf = data
            return []
        self.buf = data[cut + 1:]
        return data[:cut].split(b"\n")


def merge(reps):
    out = new()
    for r in reps:
        st = r.get("stage_times") or {}
        for k in KEYS:
            out[k] += st.get(k, 0.0)
    return {k: round(v, 6) for k, v in out.items()}
