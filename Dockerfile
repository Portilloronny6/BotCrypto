FROM python:3.14-slim-trixie AS base
WORKDIR /app
ENV PATH="/app/.venv/bin:$PATH" \
    PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    PYTHON_DOTENV_DISABLED=1 \
    MPLBACKEND=Agg

FROM base AS dependencies
COPY --from=ghcr.io/astral-sh/uv:0.14.0 /uv /usr/local/bin/uv
COPY pyproject.toml uv.lock ./
RUN uv sync --locked --no-dev --no-install-project --no-python-downloads --no-cache

FROM base AS worker
RUN useradd --create-home --uid 10001 botcrypto
COPY --from=dependencies /app/.venv /app/.venv
COPY bot/ bot/
COPY profit.png lost.png ./
USER botcrypto
RUN python -m bot --check
CMD ["python", "-m", "bot", "--paper-service"]
