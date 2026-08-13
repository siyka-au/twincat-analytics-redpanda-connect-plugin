#   docker build -t twincat-analytics-redpanda-connect-plugin .

FROM golang:1.26 AS build

ENV CGO_ENABLED=0
ENV GOOS=linux
RUN useradd -u 10001 connect

WORKDIR /go/src/github.com/siyka-au/twincat-analytics-redpanda-connect-plugin

# Update dependencies first: on unchanged go.mod/go.sum, this layer is
# cached across rebuilds.
COPY go.mod go.sum ./
RUN go mod download

COPY . .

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
COPY config/example.yaml /config.yaml

USER connect

ENTRYPOINT ["/twincat-analytics-redpanda-connect-plugin"]

CMD ["-c", "/config.yaml"]
