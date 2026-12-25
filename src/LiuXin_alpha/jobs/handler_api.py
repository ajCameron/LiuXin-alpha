"""
Define the worker-handler protocol for managed jobs.

The module keeps compatibility policy, normalization and resource ownership explicit
for callers.

Example:
    Exercise handler api through a consuming regression::

        python -m pytest -q tests/jobs/test_jobs_repository.py
"""

from __future__ import annotations

import dataclasses as dataclasses
import time as time
from abc import ABC as ABC
from abc import abstractmethod as abstractmethod
from typing import TYPE_CHECKING
from typing import Any as Any

from LiuXin_alpha_plugins.api.jobs.contracts import JobCancelled as JobCancelled
from LiuXin_alpha_plugins.api.jobs.contracts import (
    JobDeadlineExceeded as JobDeadlineExceeded,
)
from LiuXin_alpha_plugins.api.jobs.contracts import JobHandlerAPI as JobHandlerAPI
from LiuXin_alpha_plugins.api.jobs.contracts import (
    JobOutcomeFailure as JobOutcomeFailure,
)
from LiuXin_alpha_plugins.api.jobs.contracts import JobRunContext as JobRunContext
from LiuXin_alpha_plugins.api.jobs.models import JobProgressUpdate as JobProgressUpdate

if TYPE_CHECKING:
    from LiuXin_alpha.jobs.repository import JobRepository as JobRepository


class JobHandlerRegistry:
    """
    Map job kinds to handler instances.

    Example:
        Exercise JobHandlerRegistry through a consuming regression::

            python -m pytest -q tests/jobs/test_jobs_repository.py
    """

    def __init__(self) -> None:
        """
        Initialize and validate the jobhandlerregistry state.

        Example:
            Exercise JobHandlerRegistry.  init   through a consuming regression::

                python -m pytest -q tests/jobs/test_jobs_repository.py


        :return: None; validated state is stored on the receiving object.
        """
        self._handlers: dict[str, JobHandlerAPI] = {}

    def register(self, handler: JobHandlerAPI) -> None:
        """
        Perform the register operation under explicit file-format and conversion rules.

        Example:
            Exercise JobHandlerRegistry.register through a consuming regression::

                python -m pytest -q tests/jobs/test_jobs_repository.py


        :param handler: Value supplied for handler under the utility contract.
        :return: None; the operation mutates state, writes output or performs cleanup in
            place.
        """
        kind = str(getattr(handler, "job_kind", "")).strip()
        if not kind:
            raise ValueError("Handler must declare a non-blank job_kind")
        self._handlers[kind] = handler

    def get(self, job_kind: str) -> JobHandlerAPI:
        """
        Perform the get operation under explicit file-format and conversion rules.

        Example:
            Exercise JobHandlerRegistry.get through a consuming regression::

                python -m pytest -q tests/jobs/test_jobs_repository.py


        :param job_kind: Value supplied for job kind under the utility contract.
        :return: The normalized value, metadata record, path, stream result or collection
            described above.
        """
        kind = str(job_kind).strip()
        if kind not in self._handlers:
            raise KeyError(f"Unknown job kind: {job_kind!r}")
        return self._handlers[kind]

    def knows(self, job_kind: str) -> bool:
        """
        Perform the knows operation under explicit file-format and conversion rules.

        Example:
            Exercise JobHandlerRegistry.knows through a consuming regression::

                python -m pytest -q tests/jobs/test_jobs_repository.py


        :param job_kind: Value supplied for job kind under the utility contract.
        :return: The normalized value, metadata record, path, stream result or collection
            described above.
        """
        return str(job_kind).strip() in self._handlers

    def job_kinds(self) -> tuple[str, ...]:
        """
        Perform the job kinds operation under explicit file-format and conversion rules.

        Example:
            Exercise JobHandlerRegistry.job kinds through a consuming regression::

                python -m pytest -q tests/jobs/test_jobs_repository.py


        :return: The normalized value, metadata record, path, stream result or collection
            described above.
        """
        return tuple(sorted(self._handlers))


__all__ = ["JobHandlerAPI", "JobRunContext", "JobHandlerRegistry", "JobCancelled"]
