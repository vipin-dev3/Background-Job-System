"""Base classes and context objects for pluggable background job handlers."""

import uuid
from abc import ABC, abstractmethod
from collections.abc import Callable
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from app.services.storage import LocalStorageBackend


@dataclass(frozen=True)
class HandlerResult:
    """Output produced by a successful handler execution."""

    output_relative_path: str
    output_content_type: str
    metadata: dict[str, Any] = field(default_factory=dict)


@dataclass
class JobContext:
    """Execution context passed to a job handler."""

    job_id: uuid.UUID
    input_path: Path
    storage: LocalStorageBackend
    options: dict[str, Any]
    report_progress: Callable[[int], None]
    check_cancelled: Callable[[], None]


class JobHandler(ABC):
    """Abstract base class for pluggable job processors."""

    job_type: str

    @abstractmethod
    def execute(self, ctx: JobContext) -> HandlerResult:
        """Process the job input and return output storage metadata."""
