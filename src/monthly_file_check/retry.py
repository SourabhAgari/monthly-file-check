import functools
import logging
import time
from typing import Callable, Tuple, Type, TypeVar

_F = TypeVar("_F", bound=Callable)
logger = logging.getLogger(__name__)


def with_retry(
    max_attempts: int = 3,
    backoff_base: float = 2.0,
    exceptions: Tuple[Type[Exception], ...] = (Exception,),
) -> Callable[[_F], _F]:
    """Exponential-backoff retry decorator.

    Args:
        max_attempts: Total number of attempts (including the first).
        backoff_base: Seconds to wait before attempt N = backoff_base ** (N-1).
            Attempt 1 waits 0s, attempt 2 waits 2s, attempt 3 waits 4s (default).
        exceptions: Only retry on these exception types.
    """

    def decorator(func: _F) -> _F:
        @functools.wraps(func)
        def wrapper(*args, **kwargs):
            last_exc: Exception
            for attempt in range(1, max_attempts + 1):
                try:
                    return func(*args, **kwargs)
                except exceptions as exc:
                    last_exc = exc
                    if attempt == max_attempts:
                        break
                    wait = backoff_base ** (attempt - 1)
                    logger.warning(
                        "%s failed on attempt %d/%d — retrying in %.1fs. Error: %s",
                        func.__qualname__,
                        attempt,
                        max_attempts,
                        wait,
                        exc,
                    )
                    time.sleep(wait)
            logger.error(
                "%s exhausted %d attempts. Last error: %s",
                func.__qualname__,
                max_attempts,
                last_exc,
            )
            raise last_exc

        return wrapper  # type: ignore[return-value]

    return decorator
