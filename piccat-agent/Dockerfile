FROM rust:1.100.1-alpine@sha256:1906bb6dd3d6de828a5b0707f06fb35c1f1de4e79c3bceb0193df54e7caa6d32 AS build
COPY . /src
WORKDIR /src
RUN apk add build-base ca-certificates protobuf-dev protoc
ARG PROFILE=release
ARG FEATURES
RUN cargo build --profile $PROFILE --locked --package piccat-agent --package piccat-health --target $(uname -m)-unknown-linux-musl --no-default-features --features $FEATURES,

FROM scratch
COPY --from=build /src/target/*-unknown-linux-musl/*/piccat-agent /piccat-agent
COPY --from=build /src/target/*-unknown-linux-musl/*/piccat-health /piccat-health
COPY --from=build /etc/ssl/certs/ca-certificates.crt /etc/ssl/certs/ca-certificates.crt
ADD --checksum=sha256:90a6f1a7978a1b1b096dca6c57511ca48d3b8cf052f8e704baf358f34ea2f21b https://truststore.pki.rds.amazonaws.com/global/global-bundle.pem /etc/ssl/certs/rds-ca.pem
ENV POSTGRES_TLS_CA_PATH=/etc/ssl/certs/rds-ca.pem
RUN ["/piccat-agent", "--version"]
RUN ["/piccat-health", "--version"]
ENTRYPOINT ["/piccat-agent"]
