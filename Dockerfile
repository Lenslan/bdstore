FROM rust:1.89-alpine AS builder
RUN apk add --no-cache musl-dev gcc
WORKDIR /app
COPY Cargo.toml Cargo.lock ./
COPY src ./src
COPY assets ./assets
RUN cargo build --release --locked --no-default-features

FROM alpine:3.21
RUN apk add --no-cache ca-certificates
COPY --from=builder /app/target/release/bdstore /usr/local/bin/bdstore
ENV BDSTORE_LISTEN="0.0.0.0:8080" \
    BDSTORE_STORAGE_DIR="/mnt/baidu/bdstore" \
    BDSTORE_DATA_DIR="/var/lib/bdstore"
EXPOSE 8080
ENTRYPOINT ["/usr/local/bin/bdstore"]
CMD ["serve"]
