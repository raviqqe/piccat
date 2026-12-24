FROM rust:1.100.1-alpine@sha256:1906bb6dd3d6de828a5b0707f06fb35c1f1de4e79c3bceb0193df54e7caa6d32 AS build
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
