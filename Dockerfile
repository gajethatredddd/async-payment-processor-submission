FROM python:3.12-slim-trixie

# DSA-6682-1 устраняется обновлением OpenSSL из Debian Security.
RUN apt-get update && \
    apt-get install -y --no-install-recommends --only-upgrade \
        openssl libssl3t64 openssl-provider-legacy && \
    dpkg --compare-versions "$(dpkg-query -W -f='${Version}' libssl3t64)" ge '3.5.10-1~deb13u1' && \
    rm -rf /var/lib/apt/lists/*

COPY --from=ghcr.io/astral-sh/uv:0.13.13 /uv /bin/uv

WORKDIR /srv/payments
ENV PATH="/srv/payments/.venv/bin:$PATH" \
    UV_PYTHON_DOWNLOADS=never \
    PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1

COPY pyproject.toml uv.lock ./
RUN uv sync --locked --no-dev --no-install-project && \
    groupadd --system --gid 10001 payments && \
    useradd --system --uid 10001 --gid payments --no-create-home payments

COPY app ./app
COPY migrations ./migrations
COPY alembic.ini ./
USER 10001:10001
