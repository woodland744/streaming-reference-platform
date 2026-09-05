"""The 60-second schedule (U15; R26, KTD10): fixed-rate, minute-aligned ticks. A tick that finds
another writer holding the lock records skipped/lock_held; ticks that fell due while this
process's own run was still going are recorded as skipped too, one row each, and nothing catches
up. The clock and the sleep are the runner's, so tests run it on a controlled clock."""

from datetime import timedelta


class Scheduler:
    def __init__(self, runner, period_s=60, on_tick=None):
        self.runner = runner
        self.period = timedelta(seconds=period_s)
        self.on_tick = on_tick or (lambda outcome: None)   # each tick's outcome, e.g. to metrics (U16)

    def next_tick(self, after):
        """The first period boundary strictly after `after` (minute-aligned for 60 s)."""
        epoch = after.replace(hour=0, minute=0, second=0, microsecond=0)
        n = int((after - epoch) / self.period) + 1
        return epoch + n * self.period

    def run_ticks(self, count=None):
        """Run `count` scheduled ticks, missed ones included (None: forever); returns
        [(scheduled_at, outcome)]."""
        outcomes = []
        due = self.next_tick(self.runner.now())
        while count is None or len(outcomes) < count:
            wait = (due - self.runner.now()).total_seconds()
            if wait > 0:
                self.runner.sleep(wait)
            _, state = self.runner.tick(scheduled_at=due)
            outcomes.append((due, state))
            self.on_tick(state)
            print(f"{due:%Y-%m-%dT%H:%M:%SZ} {state}", flush=True)
            finished = self.runner.now()
            due += self.period
            while due <= finished and (count is None or len(outcomes) < count):   # due during our own run
                with self.runner.connect() as conn:
                    self.runner.record_tick(conn, due, "skipped", "lock_held")
                outcomes.append((due, "skipped"))
                self.on_tick("skipped")
                print(f"{due:%Y-%m-%dT%H:%M:%SZ} skipped (own run)", flush=True)
                due += self.period
            if count is None:
                outcomes.clear()   # a service runs for days: keep nothing
        return outcomes
