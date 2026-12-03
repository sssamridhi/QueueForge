FROM python:3.12-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1

WORKDIR /app

COPY pyproject.toml README.md ./
COPY queueforge ./queueforge
RUN pip install .

RUN useradd --create-home --uid 10001 queueforge
USER queueforge

EXPOSE 8000
CMD ["uvicorn", "queueforge.api.app:create_app", "--factory", "--host", "0.0.0.0", "--port", "8000"]
