FROM rust:1.99.0-alpine@sha256:0cce0a5e0e8ba67b455257a3a02a1d99005f382748789d6464460028810f1627 AS build
COPY . /src
WORKDIR /src
RUN apk add build-base ca-certificates protobuf-dev protoc
ARG PROFILE=release
ARG FEATURES
RUN cargo build --profile $PROFILE --locked --package hathaway --target $(uname -m)-unknown-linux-musl --features $FEATURES,

FROM scratch
COPY --from=build /src/target/*-unknown-linux-musl/*/hathaway /hathaway
COPY --from=build /etc/ssl/certs/ca-certificates.crt /etc/ssl/certs/ca-certificates.crt
RUN ["/hathaway", "--version"]
ENTRYPOINT ["/hathaway"]
