FROM rust:1.89-alpine AS builder
RUN apk add --no-cache musl-dev
WORKDIR /app
COPY Cargo.toml Cargo.lock ./
COPY src ./src
COPY assets ./assets
RUN cargo build --release --no-default-features

FROM alpine:3.21
RUN apk add --no-cache ca-certificates
COPY --from=builder /app/target/release/bdstore /usr/local/bin/bdstore
EXPOSE 8080
ENTRYPOINT ["/usr/local/bin/bdstore"]
CMD ["serve", "--listen", "0.0.0.0:8080", "--storage-dir", "/mnt/baidu/bdstore", "--data-dir", "/var/lib/bdstore"]
