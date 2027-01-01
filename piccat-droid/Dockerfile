FROM rust:1.101.0-alpine@sha256:8d4d01b8a90fa378730b35ca7a07c6dae02c95a3b4ca5e4905807206f26ae997 AS build
COPY . /src
WORKDIR /src
RUN apk add build-base ca-certificates protobuf-dev protoc
ARG PROFILE=release
ARG FEATURES
RUN cargo build --profile $PROFILE --locked --package piccat-droid --package piccat-health --target $(uname -m)-unknown-linux-musl --features $FEATURES,

FROM scratch
COPY --from=build /src/target/*-unknown-linux-musl/*/piccat-droid /piccat-droid
COPY --from=build /src/target/*-unknown-linux-musl/*/piccat-health /piccat-health
COPY --from=build /etc/ssl/certs/ca-certificates.crt /etc/ssl/certs/ca-certificates.crt
RUN ["/piccat-droid", "--version"]
RUN ["/piccat-health", "--version"]
ENTRYPOINT ["/piccat-droid"]
