FROM rust:1.94.1-alpine AS build
COPY . /src
WORKDIR /src
RUN apk add build-base
RUN cargo build --release --locked --target $(uname -m)-unknown-linux-musl --features aws,valkey

FROM scratch
COPY --from=build /src/target/*-unknown-linux-musl/release/hathaway /hathaway
RUN ["/hathaway", "--version"]
ENTRYPOINT ["/hathaway"]
