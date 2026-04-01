FROM rust:1.94.1-alpine@sha256:7f752ee8ea5deb9f4863d8c3f228a216a6466619882f09a44b9eda9617dc7770 AS build
COPY . /src
WORKDIR /src
RUN apk add build-base
ARG FEATURES
RUN cargo build --release --locked --target $(uname -m)-unknown-linux-musl --features $FEATURES,

FROM scratch
COPY --from=build /src/target/*-unknown-linux-musl/release/hathaway /hathaway
RUN ["/hathaway", "--version"]
ENTRYPOINT ["/hathaway"]
