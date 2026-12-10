"""File raw source adapter: the pre-existing whole-file behaviour."""
from __future__ import annotations

from .base import RawSourceAdapter, locator_path


class FileRawSourceAdapter(RawSourceAdapter):
    """Default adapter: read the located file's bytes verbatim."""

    def read_raw_bytes(self, locator: dict) -> bytes:
        return locator_path(locator).read_bytes()
