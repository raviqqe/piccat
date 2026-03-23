FROM rust:1.94.0-alpine AS build
COPY . /src
WORKDIR /src

ENV OTEL_EXPORTER_OTLP_ENDPOINT=http://localhost:4317
ENV OTEL_EXPORTER_OTLP_LOGS_ENDPOINT=http://localhost:4317
ENV OTEL_EXPORTER_OTLP_METRICS_ENDPOINT=http://localhost:4317
ENV OTEL_EXPORTER_OTLP_TRACES_ENDPOINT=http://localhost:4317

RUN env
RUN apk add build-base
RUN cargo build --release --locked --target $(uname -m)-unknown-linux-musl --features aws,valkey

FROM alpine
COPY --from=build /src/target/*-unknown-linux-musl/release/hathaway /hathaway

ENV OTEL_EXPORTER_OTLP_ENDPOINT=http://localhost:4317
ENV OTEL_EXPORTER_OTLP_LOGS_ENDPOINT=http://localhost:4317
ENV OTEL_EXPORTER_OTLP_METRICS_ENDPOINT=http://localhost:4317
ENV OTEL_EXPORTER_OTLP_TRACES_ENDPOINT=http://localhost:4317

RUN env
RUN ["/hathaway", "--version"]
ENTRYPOINT ["/hathaway"]
