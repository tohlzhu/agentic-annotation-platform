# One image for every platform process (worker, MCP tools, gateway, prep / Ray); the command selects the role.
#   docker build -t aap:dev .            (or: az acr build -r <registry> -t aap:<tag> .)
FROM ghcr.io/astral-sh/uv:0.13.12 AS uv

FROM python:3.12-slim-bookworm
COPY --from=uv /uv /usr/local/bin/uv
ENV UV_COMPILE_BYTECODE=1 UV_LINK_MODE=copy UV_PROJECT_ENVIRONMENT=/opt/venv PATH=/opt/venv/bin:$PATH \
    PYTHONUNBUFFERED=1 AAP_RECIPES_DIR=/app/recipes
WORKDIR /app
# Dependencies first (cached layer), exactly as locked; ray is included so the image also serves RayJobs.
COPY pyproject.toml uv.lock README.md ./
RUN uv sync --frozen --no-dev --extra ray --no-install-project
COPY src ./src
COPY recipes ./recipes
RUN uv sync --frozen --no-dev --extra ray && useradd --uid 10001 --create-home aap
USER 10001
ENTRYPOINT ["aap"]
CMD ["worker"]
