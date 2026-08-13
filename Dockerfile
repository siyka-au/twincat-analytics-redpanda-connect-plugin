# Build context is the parent "siyka" directory (not this repo alone), so
# both this module and its sibling ../twincat-analytics-go (depended on via
# a local go.mod replace directive, since it's unpublished) are visible:
#
#   docker build -f twincat-analytics-redpanda-connect-plugin/Dockerfile ../siyka
#
# or, via docker-compose.yml:
#
#   build:
#     context: ../siyka
#     dockerfile: twincat-analytics-redpanda-connect-plugin/Dockerfile

FROM golang:1.26 AS build

ENV CGO_ENABLED=0
ENV GOOS=linux
RUN useradd -u 10001 connect

WORKDIR /go/src/github.com/siyka-au

# Update dependencies first: on unchanged go.mod/go.sum + the replaced
# sibling module, this layer is cached across rebuilds.
COPY twincat-analytics-go ./twincat-analytics-go
COPY twincat-analytics-redpanda-connect-plugin/go.mod twincat-analytics-redpanda-connect-plugin/go.sum ./twincat-analytics-redpanda-connect-plugin/
WORKDIR /go/src/github.com/siyka-au/twincat-analytics-redpanda-connect-plugin
RUN go mod download

COPY twincat-analytics-redpanda-connect-plugin/. .

# Tag timetzdata required for the busybox base image:
# https://github.com/redpanda-data/connect/issues/897
RUN --mount=type=cache,target=/root/.cache/go-build \
    --mount=type=cache,target=/go/pkg/mod go build -tags timetzdata -ldflags="-w -s" -o twincat-analytics-redpanda-connect-plugin

FROM busybox AS package

LABEL org.opencontainers.image.source="https://github.com/siyka-au/twincat-analytics-redpanda-connect-plugin"

WORKDIR /

COPY --from=build /etc/ssl/certs/ca-certificates.crt /etc/ssl/certs/
COPY --from=build /etc/passwd /etc/passwd
COPY --from=build /go/src/github.com/siyka-au/twincat-analytics-redpanda-connect-plugin/twincat-analytics-redpanda-connect-plugin .
COPY twincat-analytics-redpanda-connect-plugin/config/example.yaml /config.yaml

USER connect

ENTRYPOINT ["/twincat-analytics-redpanda-connect-plugin"]

CMD ["-c", "/config.yaml"]
