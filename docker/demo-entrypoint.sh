#!/bin/sh
set -eu

basketdiff sync --store demo-store --csv /app/demo.csv
exec uvicorn basketdiff.api:app --host 0.0.0.0 --port 8000
