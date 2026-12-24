FROM python:3.12-slim

WORKDIR /app
COPY pyproject.toml README.md LICENSE ./
COPY src ./src
COPY eval ./eval
RUN pip install --no-cache-dir . && pipeline-doctor demo /app/demo

ENV PIPELINE_DOCTOR_PROJECT=/app/demo
# Default: MCP server on stdio. Override, e.g. `docker run --rm -it pipeline-doctor runs`
ENTRYPOINT ["pipeline-doctor"]
CMD ["serve"]
