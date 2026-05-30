FROM golang:1.26 AS builder
WORKDIR /app
COPY . .
RUN go mod tidy && \
    go build -o /out/gateway ./cmd/gateway && \
    go build -o /out/master ./cmd/master && \
    go build -o /out/reducer ./cmd/reducer && \
    go build -o /out/slave ./cmd/slave

FROM debian:bookworm-slim
WORKDIR /srv
COPY --from=builder /out/gateway /usr/local/bin/gateway
COPY --from=builder /out/master /usr/local/bin/master
COPY --from=builder /out/reducer /usr/local/bin/reducer
COPY --from=builder /out/slave /usr/local/bin/slave
CMD ["gateway"]
