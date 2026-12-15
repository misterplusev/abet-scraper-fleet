# Multi-stage Linux cloud container for abet-scraper-fleet
# Target: HuggingFace Space #2 (2 vCPU / 16 GB RAM, $0/mo) or any Linux VPS / Oracle ARM
FROM rust:1.83-slim-bookworm AS builder
WORKDIR /build
RUN apt-get update && apt-get install -y --no-install-recommends pkg-config && rm -rf /var/lib/apt/lists/*
COPY Cargo.toml ./
COPY src ./src
RUN cargo build --release

FROM debian:bookworm-slim AS runtime
RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates && rm -rf /var/lib/apt/lists/*
WORKDIR /app
COPY --from=builder /build/target/release/abet-scraper-fleet /usr/local/bin/abet-scraper-fleet
ENV RUST_LOG=info
ENV ABET_PROOF_PORT=7860
EXPOSE 7860
ENTRYPOINT ["/usr/local/bin/abet-scraper-fleet"]
CMD ["--daemon"]
