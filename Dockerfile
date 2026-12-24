# syntax=docker/dockerfile:1
# One image for a local stack (`compose.yaml`): the server, the agent and the Python SDK with its runner.

FROM rust:1.100-slim-bookworm AS build
RUN apt-get update && apt-get install -y --no-install-recommends protobuf-compiler && rm -rf /var/lib/apt/lists/*
WORKDIR /src
# The pinned toolchain, in a layer of its own so that a change of the sources does not fetch it again.
COPY rust-toolchain.toml ./
RUN rustup toolchain install
COPY Cargo.toml Cargo.lock ./
COPY crates crates
# The target directory is a cache mount, so the binaries are copied out of it in the same step.
RUN --mount=type=cache,target=/usr/local/cargo/registry \
    --mount=type=cache,target=/src/target \
    cargo build --release --locked -p ostro-server -p ostro-agent \
    && cp target/release/ostro-server target/release/ostro-agent /usr/local/bin/

FROM python:3.12-slim-bookworm
# procps: the agent reads the process table and ends tasks with its `kill`. curl: the stack's setup script.
RUN apt-get update && apt-get install -y --no-install-recommends procps curl && rm -rf /var/lib/apt/lists/*
COPY --from=build /usr/local/bin/ostro-server /usr/local/bin/ostro-agent /usr/local/bin/
COPY python/ostro /opt/ostro/ostro
ENV PYTHONPATH=/opt/ostro PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1
