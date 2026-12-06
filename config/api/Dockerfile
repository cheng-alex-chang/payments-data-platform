FROM python:3.15-slim AS base

WORKDIR /opt/project

# curl backs the container's liveness check.
RUN apt-get update \
    && apt-get install -y --no-install-recommends curl \
    && rm -rf /var/lib/apt/lists/*

FROM base AS dependencies

# Trino's lz4 dependency needs a source build on Python 3.15. Keep the compiler
# and headers in this stage so the serving image only ships the installed packages.
RUN apt-get update \
    && apt-get install -y --no-install-recommends gcc libc6-dev \
    && rm -rf /var/lib/apt/lists/*

# Dependencies are installed from the same pinned files CI uses, so the container and the test
# environment cannot drift. requirements-api.txt adds the pieces only a running server needs
# (the Trino driver and uvicorn); requirements-ci.txt supplies fastapi/pydantic.
COPY requirements-ci.txt requirements-api.txt ./
RUN python -m venv /opt/venv
ENV PATH="/opt/venv/bin:${PATH}"
RUN pip install --no-cache-dir -r requirements-ci.txt -r requirements-api.txt

FROM base

COPY --from=dependencies /opt/venv /opt/venv
ENV PATH="/opt/venv/bin:${PATH}"

COPY api/ ./api/

EXPOSE 8000

CMD ["uvicorn", "api.src.app:app", "--host", "0.0.0.0", "--port", "8000"]
