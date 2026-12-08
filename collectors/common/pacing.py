"""Pacing for bursts of parallel requests to one platform.

While requests go through, pauses shrink a little (never below min_factor of the base) and streams that were
dropped come back one at a time. When the platform signals a rate limit, pauses double, the number of parallel
streams halves and a long wait follows (1 minute per hit so far, at most max_wait). The pacer only decides;
the caller sleeps, so waits can be announced and interrupted.
"""

import random


class AdaptivePacer:
    def __init__(self, max_workers, base_pause=(1.2, 2.5), min_factor=0.7, max_factor=8.0,
                 speedup_every=25, regrow_after=100, max_wait=600, rng=None):
        self.max_workers = max(1, int(max_workers))
        self.workers = self.max_workers
        self.base_pause = base_pause
        self.min_factor = min_factor
        self.max_factor = max_factor
        self.speedup_every = speedup_every
        self.regrow_after = regrow_after
        self.max_wait = max_wait
        self.rng = rng or random.Random()
        self.factor = 1.0
        self.clean_batches = 0
        self.rate_hits = 0

    def pause_seconds(self):
        """The pause after a batch of requests."""
        return self.rng.uniform(*self.base_pause) * self.factor

    def success(self):
        """A batch went through without a rate limit. Returns True when a dropped stream was added back."""
        self.clean_batches += 1
        if self.clean_batches % self.speedup_every == 0 and self.factor > self.min_factor:
            self.factor = max(self.min_factor, self.factor * 0.85)
        if self.workers < self.max_workers and self.clean_batches >= self.regrow_after:
            self.workers += 1
            self.clean_batches = 0
            return True
        return False

    def rate_limited(self):
        """The platform asked to slow down. Returns the seconds to wait before the next batch."""
        self.rate_hits += 1
        self.clean_batches = 0
        self.factor = min(self.max_factor, max(1.0, self.factor) * 2)
        self.workers = max(1, self.workers // 2)
        return min(self.max_wait, 60 * self.rate_hits) + self.rng.randint(0, 20)
