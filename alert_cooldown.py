from collections import OrderedDict
from datetime import datetime, timedelta, timezone
from typing import Optional


def _utc_now_naive() -> datetime:
    return datetime.now(timezone.utc).replace(tzinfo=None)


class AlertCooldown:
    """Simple single-incident cooldown tracker to prevent alert storms."""

    def __init__(self, duration: timedelta):
        self.duration = duration
        self.last_sent_at: Optional[datetime] = None

    def can_send(self, now: Optional[datetime] = None) -> bool:
        current_time = now or _utc_now_naive()
        if self.last_sent_at is not None and current_time - self.last_sent_at < self.duration:
            return False
        return True

    def mark_sent(self, now: Optional[datetime] = None) -> None:
        self.last_sent_at = now or _utc_now_naive()

    def should_send(self, now: Optional[datetime] = None) -> bool:
        current_time = now or _utc_now_naive()
        if not self.can_send(current_time):
            return False
        self.mark_sent(current_time)
        return True

    def reset(self) -> None:
        self.last_sent_at = None

    def clear(self) -> None:
        self.reset()


class KeyedAlertCooldown:
    """Bounded keyed cooldown tracker with FIFO eviction and suppressed-event accounting."""

    def __init__(self, duration: timedelta, max_entries: int = 2000):
        self.duration = duration
        self.max_entries = max(1, int(max_entries))
        self._last_sent: OrderedDict[str, datetime] = OrderedDict()
        self._suppressed_counts: dict[str, int] = {}

    def can_send(self, key: str, now: Optional[datetime] = None) -> bool:
        current_time = now or _utc_now_naive()
        self._prune_if_needed(current_time)
        last_time = self._last_sent.get(key)
        if last_time is not None and current_time - last_time < self.duration:
            return False
        return True

    def record_suppressed(self, key: str) -> int:
        count = self._suppressed_counts.get(key, 0) + 1
        self._suppressed_counts[key] = count
        return count

    def get_suppressed_count(self, key: str) -> int:
        return self._suppressed_counts.get(key, 0)

    def mark_sent(self, key: str, now: Optional[datetime] = None) -> int:
        current_time = now or _utc_now_naive()
        self._last_sent[key] = current_time
        self._last_sent.move_to_end(key)
        suppressed = self._suppressed_counts.pop(key, 0)
        self._prune_if_needed(current_time)
        return suppressed

    def should_send(self, key: str, now: Optional[datetime] = None) -> bool:
        current_time = now or _utc_now_naive()
        if not self.can_send(key, current_time):
            self.record_suppressed(key)
            return False
        self.mark_sent(key, current_time)
        return True

    def reset_key(self, key: str) -> None:
        self._last_sent.pop(key, None)
        self._suppressed_counts.pop(key, None)

    def reset_all(self) -> None:
        self._last_sent.clear()
        self._suppressed_counts.clear()

    def clear(self) -> None:
        self.reset_all()

    def _prune_if_needed(self, current_time: datetime) -> None:
        if len(self._last_sent) <= self.max_entries:
            return
        expired = [k for k, v in self._last_sent.items() if current_time - v >= self.duration]
        for k in expired:
            self._last_sent.pop(k, None)
            self._suppressed_counts.pop(k, None)
        # FIFO eviction when active keys still exceed max_entries
        while len(self._last_sent) > self.max_entries:
            oldest_key, _ = self._last_sent.popitem(last=False)
            self._suppressed_counts.pop(oldest_key, None)
