# Build:  docker build -t cdk-payment-processor-bark .
# Run:    docker run -p 50051:50051 -e SERVER_ADDRESS=0.0.0.0 -e ALLOW_INSECURE=true \
#           -e BARK_MNEMONIC=... -e BARK_NETWORK=signet \
#           -e BARK_SERVER_ADDRESS=https://ark.signet.2nd.dev \
#           -e BARK_ESPLORA_ADDRESS=https://esplora.signet.2nd.dev \
#           -v bark-data:/data cdk-payment-processor-bark
FROM rust:1-bookworm AS build
RUN apt-get update && apt-get install -y --no-install-recommends protobuf-compiler && rm -rf /var/lib/apt/lists/*
WORKDIR /src
COPY . .
RUN cargo build --release --locked

FROM debian:bookworm-slim
RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates && rm -rf /var/lib/apt/lists/* \
    && useradd --system --home /data --create-home bark
COPY --from=build /src/target/release/cdk-payment-processor-bark /usr/local/bin/
USER bark
WORKDIR /data
ENV BARK_DATA_DIR=/data/bark
VOLUME ["/data"]
EXPOSE 50051 3000
ENTRYPOINT ["cdk-payment-processor-bark"]
