import threading
import time

class TokenBucket:
    """
    A simple thread-safe token bucket for rate limiting requests.
    Allows for smooth pacing of requests (e.g., 2 per second).
    """
    def __init__(self, rate_per_s: float):
        self.rate = rate_per_s
        self.tokens = 1.0
        self.last_check = time.monotonic()
        self.lock = threading.Lock()

    def acquire(self):
        with self.lock:
            while True:
                now = time.monotonic()
                elapsed = now - self.last_check
                self.last_check = now
                self.tokens = min(1.0, self.tokens + elapsed * self.rate)
                
                if self.tokens >= 1.0:
                    self.tokens -= 1.0
                    return
                
                # Sleep enough to accumulate remaining fraction of token
                sleep_time = (1.0 - self.tokens) / self.rate
                if sleep_time > 0:
                    time.sleep(sleep_time)
