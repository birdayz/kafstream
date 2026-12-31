# The other side of tests/interop.rs: librdkafka 2.15.1, in the wheel of its Python client.
FROM python:3.12-slim
COPY --from=ghcr.io/astral-sh/uv:0.12.22 /uv /usr/local/bin/uv
RUN uv pip install --system --no-cache confluent-kafka==2.15.1
COPY interop.py /app/
RUN python -c "import confluent_kafka, sys; sys.exit(confluent_kafka.libversion()[0] != '2.15.1')"
ENTRYPOINT ["python", "-u", "/app/interop.py"]
