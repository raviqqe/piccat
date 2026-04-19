FROM rust:1.95.0-alpine@sha256:606fd313a0f49743ee2a7bd49a0914bab7deedb12791f3a846a34a4711db7ed2 AS build
COPY . /src
WORKDIR /src
RUN apk add build-base
ARG PROFILE=release
ARG FEATURES
RUN --mount=type=cache,target=/src/target \
    --mount=type=cache,target=/usr/local/cargo/git \
    --mount=type=cache,target=/usr/local/cargo/registry <<EOF
  set -e
  cargo build --profile $PROFILE --locked --target $(uname -m)-unknown-linux-musl --features $FEATURES,
  cp target/*-unknown-linux-musl/*/hathaway /hathaway
EOF

FROM scratch
COPY --from=build /hathaway /hathaway
RUN ["/hathaway", "--version"]
ENTRYPOINT ["/hathaway"]
