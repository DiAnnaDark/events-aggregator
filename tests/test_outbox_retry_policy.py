import pytest

from app.application.outbox.retry_policy import retry_delay_seconds


@pytest.mark.parametrize(
    ("attempt_count", "expected_delay"),
    [
        (1, 30),
        (2, 60),
        (3, 120),
        (4, 240),
        (5, 480),
        (6, 900),
        (7, 900),
        (1000, 900),
    ],
)
def test_retry_delay_seconds(
    attempt_count: int,
    expected_delay: int,
) -> None:
    assert retry_delay_seconds(attempt_count) == expected_delay


@pytest.mark.parametrize("attempt_count", [0, -1, -10])
def test_retry_delay_rejects_non_positive_attempt_count(
    attempt_count: int,
) -> None:
    with pytest.raises(ValueError):
        retry_delay_seconds(attempt_count)
