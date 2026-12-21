# syntax=docker/dockerfile:1
FROM rust:1-bookworm AS build
WORKDIR /src
COPY Cargo.toml Cargo.lock build.rs ./
COPY src ./src
COPY ui ./ui
RUN --mount=type=cache,target=/usr/local/cargo/registry \
    --mount=type=cache,target=/src/target \
    cargo build -j 2 --locked --release --bins && \
    cp target/release/alertmanager target/release/amtool /usr/local/bin/

FROM build AS project
COPY examples ./examples
RUN --mount=type=cache,target=/usr/local/cargo/registry \
    --mount=type=cache,target=/src/target \
    cargo run -j 2 --locked --release --example kind_config > /values.json

FROM scratch AS kind-config
COPY --from=project /values.json /

FROM debian:bookworm-slim
COPY --from=build /usr/local/bin/alertmanager /usr/local/bin/amtool /usr/local/bin/
USER 10001:10001
EXPOSE 9093
ENTRYPOINT ["/usr/local/bin/alertmanager"]
