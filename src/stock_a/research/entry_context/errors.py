"""Stock A研究entry_errors职责模块。"""

from __future__ import annotations

from typing import Any, Iterable, Mapping, Sequence


def _unpickle_research_entry_error(
    code: str, message: str, context: dict[str, Any]
) -> "ResearchEntryError":
    return ResearchEntryError(code, message, context=context)


class ResearchEntryError(ValueError):
    """研究入口输入或已声明能力不可用。"""

    def __init__(
        self, code: str, message: str, *, context: dict[str, Any] | None = None
    ):
        super().__init__(message)
        self.code = code
        self.context = dict(context or {})

    def __reduce__(self) -> tuple[Any, tuple[str, str, dict[str, Any]]]:
        return (
            _unpickle_research_entry_error,
            (self.code, str(self), dict(self.context)),
        )
