FROM docker.io/library/rust:1.98.1-bookworm AS build

WORKDIR /src
COPY Cargo.toml Cargo.lock ./
COPY crates/ crates/
COPY web/index.html web/index.html
COPY web/chat/dist/ web/chat/dist/
RUN RUSTFLAGS="--remap-path-prefix=/src=/build/cuemesh --remap-path-prefix=/usr/local/cargo=/build/cargo" \
    cargo build --locked --release --bin cuemesh --features web-chat

FROM docker.io/library/debian:bookworm

RUN apt-get update \
    && apt-get install --no-install-recommends --yes ca-certificates libssl3 \
    && rm -rf /var/lib/apt/lists/* \
    && useradd --create-home --uid 10001 cuemesh \
    && mkdir -p /app/manifests /var/lib/cuemesh/data /var/lib/cuemesh/run \
    && chown -R cuemesh:cuemesh /app /var/lib/cuemesh

COPY --from=build /src/target/release/cuemesh /usr/local/bin/cuemesh
COPY examples/cuemesh/ /app/manifests/
COPY examples/integrations/ /app/examples/integrations/
COPY examples/channels/ /app/examples/channels/
COPY skills/ /app/skills/
COPY python/dist/*.whl /app/python/
COPY START-HERE.md /app/START-HERE.md
COPY LICENSE /app/LICENSE

ENV CUEMESH_HOME=/var/lib/cuemesh \
    CUEMESH_DIR=/app/manifests \
    CUEMESH_DATABASE_URL=/var/lib/cuemesh/data/cuemesh.db

USER cuemesh
WORKDIR /app
VOLUME ["/var/lib/cuemesh"]
EXPOSE 7474
ENTRYPOINT ["cuemesh"]
CMD ["serve", "--mode", "remote", "--bind", "0.0.0.0:7474"]
