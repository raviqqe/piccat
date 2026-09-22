FROM rust:1.98.1-alpine@sha256:7cc1c22d77d9432f7fe012a70e6d3e555af54c2a6832700ed7d553f1769ae89f AS build
COPY . /src
WORKDIR /src
RUN apk add build-base ca-certificates protoc
ARG PROFILE=release
ARG FEATURES
RUN cargo build --profile $PROFILE --locked --package hathaway --target $(uname -m)-unknown-linux-musl --features $FEATURES,

FROM scratch
COPY --from=build /src/target/*-unknown-linux-musl/*/hathaway /hathaway
COPY --from=build /etc/ssl/certs/ca-certificates.crt /etc/ssl/certs/ca-certificates.crt
RUN ["/hathaway", "--version"]
ENTRYPOINT ["/hathaway"]
