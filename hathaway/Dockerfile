FROM rust:1.99.1-alpine@sha256:7e9e2d068a107a2adafd19930011178d14a78326053cd4c3a9f7ad3fd049557d AS build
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
