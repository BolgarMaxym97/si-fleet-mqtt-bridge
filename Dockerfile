FROM python:3.12-slim

RUN pip install --no-cache-dir uv

WORKDIR /app

# Install dependencies first (layer cache). package=false in pyproject means
# uv only builds the dependency venv, it does not try to build this project.
COPY pyproject.toml ./
COPY uv.lock* ./
RUN uv sync --no-dev

# App code (run as modules from /app, which is on sys.path)
COPY . .
ENV PATH="/app/.venv/bin:$PATH"
ENV PYTHONUNBUFFERED=1

# Default to the bridge; the emulator service overrides this command.
CMD ["python", "-m", "fleet_bridge"]
