FROM python:3.11-slim

WORKDIR /app
COPY requirements.lock requirements-build.lock ./
RUN python -m pip install --no-cache-dir --require-hashes -r requirements.lock \
    && python -m pip install --no-cache-dir --require-hashes -r requirements-build.lock
COPY pyproject.toml README.md ./
COPY src ./src
COPY fixtures/demo.csv ./demo.csv
COPY docker/demo-entrypoint.sh /usr/local/bin/basketdiff-demo
RUN python -m pip install --no-cache-dir --no-deps --no-build-isolation . \
    && chmod +x /usr/local/bin/basketdiff-demo

EXPOSE 8000
CMD ["/usr/local/bin/basketdiff-demo"]
