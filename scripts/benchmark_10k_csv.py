"""Measure streaming CSV validation throughput without a database or retained output."""

import csv
import io
import time
from collections.abc import Sequence
from uuid import uuid4

from basketdiff.adapters.csv import SupermarketCSVAdapter
from basketdiff.schemas import DeadLetterRecord


class DiscardDeadLetters:
    def write_many(self, records: Sequence[DeadLetterRecord]) -> None:
        """Discard the empty dead-letter stream for a clean synthetic input."""


def main() -> None:
    rows = 10_000
    source = io.StringIO()
    writer = csv.writer(source)
    writer.writerow(("sku", "title", "price", "quantity_text"))
    for index in range(rows):
        writer.writerow((f"sku-{index}", f"Product {index}", "19.99", "500 g"))
    source.seek(0)
    adapter = SupermarketCSVAdapter(
        source,
        store="benchmark-store",
        sync_run_id=uuid4(),
        dead_letter_sink=DiscardDeadLetters(),
    )
    started = time.perf_counter()
    count = sum(1 for _ in adapter.fetch_stream())
    elapsed = time.perf_counter() - started
    print(
        f"validated_rows={count} elapsed_seconds={elapsed:.3f} "
        f"rows_per_second={count / elapsed:.0f}"
    )


if __name__ == "__main__":
    main()
