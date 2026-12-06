# syntax=docker/dockerfile:1

# Build stage: compile the openhome-endpoint binary. ALSA headers are needed
# by cpal's Linux audio output.
FROM rust:1-bookworm AS builder
WORKDIR /src

RUN apt-get update \
    && apt-get install -y --no-install-recommends libasound2-dev pkg-config \
    && rm -rf /var/lib/apt/lists/*

COPY Cargo.toml Cargo.lock ./
COPY crates crates
COPY tests tests

# Note: no cache mounts for the build directory — BuildKit cache mounts are
# not captured in image layers. CI relies on the GHA layer cache instead
# (see .github/workflows/docker.yml).
RUN cargo build --release -p openhome-endpoint

# Runtime stage: slim image with only the ALSA runtime library.
FROM debian:bookworm-slim

RUN apt-get update \
    && apt-get install -y --no-install-recommends libasound2 \
    && rm -rf /var/lib/apt/lists/* \
    && useradd --system --uid 10001 --no-create-home --shell /usr/sbin/nologin openhome

COPY --from=builder /src/target/release/openhome-endpoint /usr/local/bin/openhome-endpoint

USER openhome

# SSDP discovery and Songcast rely on multicast/GENA and bind ephemeral
# ports, so the container should run with host networking:
#   docker run --network host ghcr.io/nchapman/openhome-rs \
#     --room "Living Room" --name "OpenHome Endpoint"
ENTRYPOINT ["openhome-endpoint"]
