# syntax=docker/dockerfile:1
# One image for a local stack (`compose.yaml`): the server with the console's app, the agent, the Python SDK with its
# runner, and the programs that the demo flows run as command tasks.

FROM rust:1.100-slim-bookworm AS build
RUN apt-get update && apt-get install -y --no-install-recommends protobuf-compiler && rm -rf /var/lib/apt/lists/*
WORKDIR /src
# The pinned toolchain, in a layer of its own so that a change of the sources does not fetch it again.
COPY rust-toolchain.toml ./
RUN rustup toolchain install
COPY Cargo.toml Cargo.lock ./
COPY crates crates
COPY examples/example-task examples/example-task
# The target directory is a cache mount, so the binaries are copied out of it in the same step.
RUN --mount=type=cache,target=/usr/local/cargo/registry \
    --mount=type=cache,target=/src/target \
    cargo build --release --locked -p ostro-server -p ostro-agent -p ostro-example-task \
    && cp target/release/ostro-server target/release/ostro-agent target/release/ostro-example-task /usr/local/bin/

# The console's app. It writes its client from the servers' protocol, with the tools its lockfile pins.
FROM node:24-bookworm-slim AS console
WORKDIR /src/ui
COPY ui/package.json ui/package-lock.json ./
RUN --mount=type=cache,target=/root/.npm npm ci
COPY crates/proto/console.proto ../crates/proto/
COPY ui ./
RUN npm run build

FROM python:3.12-slim-bookworm
# For the stack's setup script.
RUN apt-get update && apt-get install -y --no-install-recommends curl && rm -rf /var/lib/apt/lists/*
COPY --from=build /usr/local/bin/ostro-server /usr/local/bin/ostro-agent /usr/local/bin/ostro-example-task /usr/local/bin/
COPY --chmod=755 examples/add-one.sh /usr/local/bin/
COPY --from=console /src/ui/dist /usr/share/ostro/console
COPY python/ostro /opt/ostro/ostro
ENV PYTHONPATH=/opt/ostro PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1
# Not root, which could replace the programs above: a task runs as the agent's user, and what it put in the agent's place
# would get the agent's keys at the next start. The directory is the agent's, and a new volume there takes its owner.
RUN useradd --uid 10001 --no-create-home --shell /usr/sbin/nologin ostro && install -d -o ostro -g ostro /var/lib/ostro
USER ostro
