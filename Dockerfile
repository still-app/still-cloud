FROM rust:1.100-bookworm AS builder
WORKDIR /workspace
COPY Cargo.toml Cargo.lock ./
COPY src ./src
COPY migrations ./migrations
ARG CARGO_BUILD_JOBS=2
RUN cargo build --locked --release --bin still-cloud --jobs "${CARGO_BUILD_JOBS}"

FROM debian:bookworm-slim
RUN apt-get update     && apt-get install -y --no-install-recommends ca-certificates curl     && rm -rf /var/lib/apt/lists/*     && install -d -o 65532 -g 65532 -m 0750 /var/lib/still-cloud/blobs
COPY --from=builder /workspace/target/release/still-cloud /usr/local/bin/still-cloud
COPY LICENSE /usr/share/licenses/still-cloud/LICENSE
ENV STILL_CLOUD_BLOB_DIR=/var/lib/still-cloud/blobs
USER 65532:65532
EXPOSE 8080
HEALTHCHECK --interval=15s --timeout=5s --start-period=15s --retries=5     CMD curl -fsS http://127.0.0.1:8080/readyz || exit 1
ENTRYPOINT ["/usr/local/bin/still-cloud"]
