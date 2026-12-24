"""Shared adapter base."""
from __future__ import annotations


class TranscriptSourceAdapter:
    def read_redacted_transcript(self, request: dict) -> str:
        raise NotImplementedError

    def read_redacted_transcript_with_identity(self, request: dict):
        """(redacted text, capture key_rowids)를 반환한다. identity를 지원하지 않는
        provider는 None을 돌려준다. mutable source에서는 text와 key가 반드시 같은
        단일 읽기에서 나와야 하므로, 지원 provider는 이 메서드 하나로 함께 읽는다."""
        return self.read_redacted_transcript(request), None
