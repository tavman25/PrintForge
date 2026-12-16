FROM rust:bookworm AS build
WORKDIR /src
COPY proto proto
COPY edge-ai edge-ai
COPY edge-agent edge-agent
WORKDIR /src/edge-agent
RUN cargo build --release

FROM debian:bookworm-slim
RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates && rm -rf /var/lib/apt/lists/*
COPY --from=build /src/edge-agent/target/release/edge-agent /usr/local/bin/edge-agent
ENV GRPC_ENDPOINT=http://orchestrator:9090
ENTRYPOINT ["edge-agent"]
