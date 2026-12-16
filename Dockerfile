# syntax=docker/dockerfile:1
FROM golang:1.27-alpine AS build

# Go module proxy, overridable for slow or restricted networks:
#   docker build --build-arg GOPROXY=https://goproxy.cn,direct .
# In mainland China use GOSUMDB=sum.golang.google.cn; set it to off only when
# the proxy cannot reach any checksum database.
ARG GOPROXY=https://proxy.golang.org,direct
ARG GOSUMDB=sum.golang.org
ARG VERSION=dev
ARG COMMIT=unknown
ENV GOPROXY=${GOPROXY} \
    GOSUMDB=${GOSUMDB}

WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
# Pure Go (modernc.org/sqlite), so the result is a static binary.
RUN CGO_ENABLED=0 GOOS=linux go build -trimpath \
    -ldflags="-s -w -X main.version=${VERSION} -X main.commit=${COMMIT}" \
    -o /out/bsb-mirror ./cmd/bsb-mirror

FROM alpine:3.25

RUN addgroup -S bsb \
    && adduser -S -G bsb bsb \
    && mkdir -p /data \
    && chown bsb:bsb /data

# The Go toolchain image already ships CA certificates; copying them keeps the
# runtime stage buildable without network access to an apk mirror.
COPY --from=build /etc/ssl/certs/ca-certificates.crt /etc/ssl/certs/ca-certificates.crt
COPY --from=build /out/bsb-mirror /usr/local/bin/bsb-mirror

USER bsb

ENV HOST=0.0.0.0 \
    PORT=9867 \
    DATA_DIR=/data \
    LOG_LEVEL=info

EXPOSE 9867

HEALTHCHECK --interval=30s --timeout=5s --start-period=10s --retries=3 \
    CMD wget -q -O /dev/null "http://127.0.0.1:${PORT}/api/ready" || exit 1

ENTRYPOINT ["bsb-mirror"]
CMD ["serve"]
