# syntax=docker/dockerfile:1

# ── Builder ──────────────────────────────────────────────────────
FROM rust:1.97-slim-trixie AS builder
# make builds jemalloc (tikv-jemalloc-sys) for channel-server.
RUN apt-get update && apt-get install -y --no-install-recommends make \
    && rm -rf /var/lib/apt/lists/*
WORKDIR /src
COPY Cargo.toml Cargo.lock ./
COPY backlog-core/Cargo.toml ./backlog-core/Cargo.toml
COPY backlog-core/src ./backlog-core/src
COPY backlog-server/Cargo.toml ./backlog-server/Cargo.toml
COPY backlog-server/src ./backlog-server/src
COPY channel-server/Cargo.toml ./channel-server/Cargo.toml
COPY channel-server/src ./channel-server/src
RUN --mount=type=cache,target=/usr/local/cargo/registry \
    --mount=type=cache,target=/src/target \
    cargo build --release --locked -p backlog_server -p channel_server \
    && cp target/release/backlog-server /usr/local/bin/backlog-server \
    && cp target/release/channel-server /usr/local/bin/channel-server

# ── Runtime ──────────────────────────────────────────────────────
FROM debian:trixie-slim
RUN apt-get update && apt-get install -y --no-install-recommends \
        redis-tools \
        rsync \
        openssh-client \
    && rm -rf /var/lib/apt/lists/*
COPY --from=builder /usr/local/bin/backlog-server /usr/local/bin/
COPY --from=builder /usr/local/bin/channel-server /usr/local/bin/
# Runs as the scrape user so every file it writes is owned by 1002.
USER 1002:1002
ENTRYPOINT ["backlog-server"]
CMD ["serve"]
