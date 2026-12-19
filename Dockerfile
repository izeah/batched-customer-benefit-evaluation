# syntax=docker/dockerfile:1

# ---------- Stage 1: build ----------
# Full toolchain image. Zen Engine embeds QuickJS (C code), so we need a C
# compiler, which the official Rust image already ships.
FROM rust:1.100-slim-trixie AS build
WORKDIR /app

COPY Cargo.toml Cargo.lock ./
COPY src ./src
COPY migrations ./migrations
COPY rules ./rules

# BuildKit cache mounts keep the crate registry and compiled dependencies
# between builds, so a code-only change rebuilds in seconds, not minutes.
RUN --mount=type=cache,target=/usr/local/cargo/registry \
    --mount=type=cache,target=/app/target \
    cargo build --release --locked \
    && cp target/release/benefit-evaluator /benefit-evaluator

# ---------- Stage 2: runtime ----------
# Distroless: glibc + CA certificates only. No shell, no package manager,
# runs as a non-root user. Small attack surface, which matters for a bank.
FROM gcr.io/distroless/cc-debian13:nonroot
COPY --from=build /benefit-evaluator /usr/local/bin/benefit-evaluator
# 8080: API. 8081: worker health/status (internal).
EXPOSE 8080 8081
# One image, several roles: `api` (default), `worker`, `migrate`, `healthcheck`.
ENTRYPOINT ["/usr/local/bin/benefit-evaluator"]
CMD ["api"]
