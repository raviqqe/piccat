FROM rust:1.94.0-alpine AS build
COPY . /src
WORKDIR /src
RUN apk add build-base ca-certificates
RUN cargo build --release --locked --target $(uname -m)-unknown-linux-musl --features aws,valkey

FROM scratch
COPY --from=build /etc/ssl/certs/ca-certificates.crt /etc/ssl/certs/ca-certificates.crt
COPY --from=build /src/target/*-unknown-linux-musl/release/hathaway /hathaway
RUN ["/hathaway", "--version"]
ENTRYPOINT ["/hathaway"]
