FROM rust:1.89.0-alpine3.20 AS builder

WORKDIR /usr/src

RUN apk add --no-cache musl-dev pkgconfig openssl-dev openssl-libs-static curl

COPY . .

RUN cargo build --release

FROM alpine:3.20

WORKDIR /usr/src

COPY --from=builder /usr/src/target/release/indexer .

# Run unprivileged. /app/data (KASIA_INDEXER_DB_ROOT in docker-compose.yaml) is created owned by
# that user, so a fresh named volume mounted there is writable. A volume first created by an older
# image that ran as root needs `chown -R 10001:10001` once.
RUN addgroup -S -g 10001 kasia && adduser -S -D -H -u 10001 -G kasia kasia \
    && mkdir -p /app/data && chown kasia:kasia /app/data
USER kasia

CMD ["./indexer"]
