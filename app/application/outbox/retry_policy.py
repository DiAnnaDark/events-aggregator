MAX_ATTEMPTS = 5
BASE_RETRY_DELAY_SECONDS = 30
MAX_RETRY_DELAY_SECONDS = 900


def retry_delay_seconds(attempt_count: int) -> int:
    if attempt_count <= 0:
        raise ValueError("Attempt count must be positive")

    delay = BASE_RETRY_DELAY_SECONDS

    for _ in range(attempt_count - 1):
        delay = min(delay * 2, MAX_RETRY_DELAY_SECONDS)

        if delay == MAX_RETRY_DELAY_SECONDS:
            break

    return delay
