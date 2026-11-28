FROM python:3.12-slim

WORKDIR /app

# Install pinned uv — needed because groai-fi-datastore-shared uses uv_build
# as its build backend, which plain pip cannot bootstrap.
COPY --from=ghcr.io/astral-sh/uv:0.11.6 /uv /usr/local/bin/uv

# Copy pyproject.toml and uv.lock to guarantee exact versions
COPY pyproject.toml uv.lock ./

# Install dependencies using exact locked versions. 
# This automatically creates a virtual environment (.venv) inside the container.
RUN uv sync --locked --no-dev --no-cache

# Ensure the virtual environment is used for all python commands
ENV PATH="/app/.venv/bin:$PATH"

# Version for cache busting and runtime visibility
ARG VERSION_TAG=latest
ENV VERSION_TAG=$VERSION_TAG

# Copy the rest of the source code
COPY . .

# Run directly via the locked .venv python (avoids runtime uv sync/cache work)
CMD ["python", "main.py"]
