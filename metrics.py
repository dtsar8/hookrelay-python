"""Minimal Prometheus exposition (hand-rolled, same semantics as Rust/Go)."""
import threading

BUCKETS = [0.01, 0.05, 0.1, 0.5, 1.0, 5.0, 10.0]


class Metrics:
    def __init__(self):
        self._lock = threading.Lock()
        self._counters = {}
        self._bucket_counts = [0] * len(BUCKETS)
        self._duration_sum = 0.0
        self._duration_count = 0

    def inc(self, endpoint_id, status):
        with self._lock:
            key = (endpoint_id, status)
            self._counters[key] = self._counters.get(key, 0) + 1

    def observe(self, seconds):
        with self._lock:
            self._duration_sum += seconds
            self._duration_count += 1
            for i, le in enumerate(BUCKETS):
                if seconds <= le:
                    self._bucket_counts[i] += 1
                    break

    def render(self):
        with self._lock:
            lines = [
                "# HELP webhook_delivery_total Deliveries by endpoint and outcome",
                "# TYPE webhook_delivery_total counter",
            ]
            for (endpoint_id, status) in sorted(self._counters):
                lines.append(
                    f'webhook_delivery_total{{endpoint_id="{endpoint_id}",status="{status}"}} '
                    f"{self._counters[(endpoint_id, status)]}")
            lines += [
                "# HELP webhook_delivery_duration_seconds Duration of delivery HTTP calls",
                "# TYPE webhook_delivery_duration_seconds histogram",
            ]
            cumulative = 0
            for i, le in enumerate(BUCKETS):
                cumulative += self._bucket_counts[i]
                lines.append(
                    f'webhook_delivery_duration_seconds_bucket{{le="{le}"}} {cumulative}')
            lines.append(
                f'webhook_delivery_duration_seconds_bucket{{le="+Inf"}} {self._duration_count}')
            lines.append(f"webhook_delivery_duration_seconds_sum {self._duration_sum}")
            lines.append(f"webhook_delivery_duration_seconds_count {self._duration_count}")
            return "\n".join(lines) + "\n"
