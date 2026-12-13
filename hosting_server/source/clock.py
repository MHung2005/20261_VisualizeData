"""Virtual clock: virtual_now = v0 + speed * (wall_now - wall0)."""
import time
from datetime import datetime, timedelta


class VirtualClock:
    def __init__(self, v0: datetime, speed: float):
        self.v0, self.speed, self.wall0 = v0, speed, time.time()

    def now(self) -> datetime:
        return self.v0 + timedelta(seconds=(time.time() - self.wall0) * self.speed)


# --- virtual-time slices (lockstep mode) -------------------------------------------------------------------------
# Mirrored by airflow/include/landing.py:floor_slice (separate image, cannot import this module): keep both in sync.
SLICE_MINUTES = 15


def floor_slice(ts: datetime, minutes: int = SLICE_MINUTES) -> datetime:
    """Largest slice boundary <= ts (boundaries are multiples of ``minutes`` from midnight)."""
    base = ts.replace(second=0, microsecond=0)
    return base - timedelta(minutes=base.minute % minutes)


def is_boundary(ts: datetime, minutes: int = SLICE_MINUTES) -> bool:
    return floor_slice(ts, minutes) == ts


def next_boundary(ts: datetime, minutes: int = SLICE_MINUTES) -> datetime:
    """Smallest slice boundary strictly greater than ts."""
    return floor_slice(ts, minutes) + timedelta(minutes=minutes)


def ceil_slice(ts: datetime, minutes: int = SLICE_MINUTES) -> datetime:
    return ts if is_boundary(ts, minutes) else next_boundary(ts, minutes)
