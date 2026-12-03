# One image for every QueueForge process: the API (default command), `queueforge
# worker`, `queueforge scheduler`, `queueforge migrate` and `queueforge purge`.

# --- build: install the package and its dependencies into a virtualenv ----------------
FROM python:3.12-slim AS build

ENV PIP_NO_CACHE_DIR=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1

RUN python -m venv /venv
ENV PATH=/venv/bin:$PATH
WORKDIR /src

# Dependencies first, in their own layer: editing the code does not reinstall them.
# The package's version comes from queueforge/__init__.py, so that file comes along.
COPY pyproject.toml README.md ./
COPY queueforge/__init__.py queueforge/__init__.py
RUN pip install .

COPY queueforge ./queueforge
RUN pip install --no-deps --force-reinstall . \
    && python -m compileall -q /venv

# --- runtime: the virtualenv on a clean base, no build tools, not root ------------------
FROM python:3.12-slim

# LIVENESS_FILE is touched by workers and schedulers for their health checks
# (docs/06 M5): python -m queueforge.healthcheck /tmp/queueforge.alive 30
ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PATH=/venv/bin:$PATH \
    LIVENESS_FILE=/tmp/queueforge.alive

COPY --from=build /venv /venv

# The code is owned by root and read-only to the process that runs it.
RUN useradd --create-home --uid 10001 queueforge
USER queueforge
WORKDIR /home/queueforge

EXPOSE 8000
# WEB_CONCURRENCY sets the number of API processes (default 1). With more than one,
# uvicorn's supervisor kills a process that misses a ping for the health-check
# timeout. Its 5 s default killed busy processes mid-request on a saturated host
# (docs/06 M5), so allow 30 s.
CMD ["uvicorn", "queueforge.api.app:create_app", "--factory", "--host", "0.0.0.0", "--port", "8000",      "--timeout-worker-healthcheck", "30"]
