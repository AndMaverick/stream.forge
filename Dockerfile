# stream.forge broker and admin tool image.
# Build:  docker build -t streamforge:dev --build-arg VERSION=dev .
# The Go toolchain version is pinned; the image holds two static binaries and
# nothing else (no shell, no package manager).
FROM golang:1.24.7-bookworm AS build
WORKDIR /src
COPY go.mod ./
COPY . .
ARG VERSION=dev
RUN CGO_ENABLED=0 go build -trimpath -ldflags "-s -w -X main.Version=${VERSION}" -o /out/streamforged ./cmd/streamforged \
 && CGO_ENABLED=0 go build -trimpath -ldflags "-s -w -X main.Version=${VERSION}" -o /out/sfctl ./cmd/sfctl \
 && mkdir -p /out/data

FROM gcr.io/distroless/static-debian12:nonroot
COPY --from=build /out/streamforged /usr/local/bin/streamforged
COPY --from=build /out/sfctl /usr/local/bin/sfctl
COPY --from=build --chown=65532:65532 /out/data /data
VOLUME ["/data"]
EXPOSE 9092 9093
# Configuration comes from SF_* environment variables or flags (see docs/API.md).
# There is deliberately no default for authentication: the container refuses to
# start without SF_AUTH_FILE or SF_INSECURE_ANONYMOUS=true.
ENV SF_DATA=/data SF_LISTEN=0.0.0.0:9092 SF_HTTP=0.0.0.0:9093
USER nonroot
ENTRYPOINT ["/usr/local/bin/streamforged"]
