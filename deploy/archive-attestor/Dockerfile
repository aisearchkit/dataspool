# SPDX-License-Identifier: AGPL-3.0-or-later
FROM rust:1-bookworm AS builder
RUN apt-get update && apt-get install -y --no-install-recommends build-essential clang libclang-dev llvm-dev protobuf-compiler pkg-config libssl-dev cmake && rm -rf /var/lib/apt/lists/*
WORKDIR /src
COPY . .
ENV CXXFLAGS="-include cstdint"
RUN cargo build --release --locked --bin archive-attestor

FROM debian:bookworm-slim
RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates libstdc++6 && rm -rf /var/lib/apt/lists/*
COPY --from=builder /src/target/release/archive-attestor /usr/local/bin/archive-attestor
USER 65532:65532
EXPOSE 8091
ENTRYPOINT ["/usr/local/bin/archive-attestor"]
