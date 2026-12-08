"""Background probes the healer relies on: is the internet up, is there disk space left."""

import threading
import time

from pipeline.util import free_disk_gb, tcp_probe, utc_now_iso


class HealthProbes:
    def __init__(self, data_dir, *, internet=None, min_free_gb=1.0):
        internet = internet or {}
        self.data_dir = data_dir
        self.internet_enabled = internet.get('enabled', True)
        self.targets = internet.get('targets') or ['1.1.1.1:443', '8.8.8.8:53']
        self.interval = float(internet.get('interval_seconds', 15))
        self.min_free_gb = float(min_free_gb)
        self.internet_up = True
        self.internet_checked_at = None
        self.internet_down_since = None
        self.disk_free_gb = free_disk_gb(data_dir)
        self.disk_checked_at = utc_now_iso()
        self._stop = threading.Event()
        self._listeners = []

    def on_change(self, callback):
        self._listeners.append(callback)

    def _notify(self, what, value):
        for callback in self._listeners:
            try:
                callback(what, value)
            except Exception:
                pass

    def check_internet(self):
        if not self.internet_enabled:
            return True
        up = any(tcp_probe(target, timeout=3) for target in self.targets)
        self.internet_checked_at = utc_now_iso()
        if up != self.internet_up:
            self.internet_up = up
            self.internet_down_since = None if up else time.time()
            self._notify('internet', up)
        return up

    def check_disk(self):
        self.disk_free_gb = free_disk_gb(self.data_dir)
        self.disk_checked_at = utc_now_iso()
        return self.disk_free_gb

    @property
    def disk_low(self):
        return self.disk_free_gb is not None and self.disk_free_gb < self.min_free_gb

    def start(self):
        def loop():
            last_disk = 0
            while not self._stop.is_set():
                self.check_internet()
                if time.monotonic() - last_disk > 30:
                    was_low = self.disk_low
                    self.check_disk()
                    last_disk = time.monotonic()
                    if self.disk_low != was_low:
                        self._notify('disk', self.disk_low)
                # While the internet is down, check more often so retries resume quickly.
                self._stop.wait(self.interval if self.internet_up else 5)
        threading.Thread(target=loop, name='health-probes', daemon=True).start()

    def stop(self):
        self._stop.set()
