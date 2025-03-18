"""Adapter contracts shared by partner feed implementations."""

from collections.abc import Iterator, Sequence
from typing import Protocol, runtime_checkable

from basketdiff.schemas import DeadLetterRecord, RawPartnerItem


class DeadLetterSink(Protocol):
    """Durable batch writer; implementations must raise when records cannot be stored."""

    def write_many(self, records: Sequence[DeadLetterRecord]) -> None: ...


@runtime_checkable
class BaseStoreAdapter(Protocol):
    """A source-specific feed converted to the common partner-item contract."""

    def fetch_stream(self) -> Iterator[RawPartnerItem]: ...


class AdapterFeedError(RuntimeError):
    """Raised when the source feed cannot be safely parsed or continued."""
