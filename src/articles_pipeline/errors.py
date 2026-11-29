"""Exceptions that tell the Airflow glue whether a retry can help.

NonRetryableError subclasses are turned into AirflowFailException, so the task fails
at once instead of retrying three times with the same bad input. Everything else
(network errors, a busy lock, a database restart) is left to Airflow's retries.
"""


class PipelineError(Exception):
    """Base class for errors raised by the pipeline code."""


class NonRetryableError(PipelineError):
    """Retrying the task cannot fix this; a person has to look."""


class WatermarkMissingError(NonRetryableError):
    """Scheduled incremental run, but the backfill has not initialised the watermark."""


class InvalidWindowError(NonRetryableError):
    """Manual rerun parameters (start_time / end_time) are invalid."""


class DataQualityError(NonRetryableError):
    """A critical data-quality check failed."""


class BackfillIncompleteError(NonRetryableError):
    """The watermark cannot be initialised while backfill chunks are still pending."""


class ReconcileLimitError(NonRetryableError):
    """Reconcile found far more missing rows than a daily repair should handle."""


class LockBusyError(PipelineError):
    """Another pipeline job holds the advisory lock. Retryable."""
