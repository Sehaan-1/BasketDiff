#!/bin/sh
set -eu

# The demo sync needs PostgreSQL; retry transient connection failures
# (exit code 2 from the CLI) instead of dying on a slow first boot.
# A quarantined snapshot (exit code 3) still starts the API so the
# operator can inspect the run and approve it.
attempt=0
max_attempts=30
until basketdiff sync --store demo-store --csv /app/demo.csv; do
    status=$?
    if [ "$status" -eq 3 ]; then
        echo "basketdiff-demo: demo sync quarantined; starting API for inspection" >&2
        break
    fi
    attempt=$((attempt + 1))
    if [ "$attempt" -ge "$max_attempts" ]; then
        echo "basketdiff-demo: demo sync failed after $max_attempts attempts (exit $status)" >&2
        exit "$status"
    fi
    echo "basketdiff-demo: demo sync failed (exit $status); retry $attempt/$max_attempts in 2s" >&2
    sleep 2
done

exec uvicorn basketdiff.api:app --host 0.0.0.0 --port 8000
