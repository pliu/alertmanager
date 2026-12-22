# syntax=docker/dockerfile:1
FROM rust:1-bookworm AS build
WORKDIR /src
COPY Cargo.toml Cargo.lock build.rs ./
COPY src ./src
COPY ui ./ui
ARG ALERTMANAGER_REVISION
RUN --mount=type=cache,target=/usr/local/cargo/registry \
    --mount=type=cache,target=/src/target \
    cargo build -j 2 --locked --release --bins && \
    target/release/alertmanager --version | grep -F "(revision ${ALERTMANAGER_REVISION:-unknown})" && \
    cp target/release/alertmanager target/release/amtool target/release/config-sync target/release/canary target/release/alertmanager-mcp target/release/load-test /usr/local/bin/

FROM build AS project
# Reuse production dependencies. Cargo examples also enable test features.
COPY examples/kind_config.rs ./src/bin/kind_config.rs
RUN --mount=type=cache,target=/usr/local/cargo/registry \
    --mount=type=cache,target=/src/target \
    cargo build -j 2 --locked --release --bin kind_config && \
    cp target/release/kind_config /usr/local/bin/
COPY examples ./examples
RUN kind_config > /configmaps.json

FROM scratch AS kind-config
COPY --from=project /configmaps.json /

FROM debian:bookworm-slim
COPY --from=build /usr/local/bin/alertmanager /usr/local/bin/amtool /usr/local/bin/config-sync /usr/local/bin/canary /usr/local/bin/alertmanager-mcp /usr/local/bin/load-test /usr/local/bin/
USER 10001:10001
EXPOSE 9093
ENTRYPOINT ["/usr/local/bin/alertmanager"]
