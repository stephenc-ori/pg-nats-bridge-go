FROM golang:1.26-alpine AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o /pg-nats-bridge ./cmd/pg-nats-bridge

# Static binary, no shell, runs as nonroot.
FROM gcr.io/distroless/static-debian12:nonroot
COPY --from=build /pg-nats-bridge /pg-nats-bridge
EXPOSE 8080
# Configuration comes from PGNB_* env vars by default; mount a YAML file and
# pass ["-config", "/etc/pg-nats-bridge/config.yaml"] to use one.
ENTRYPOINT ["/pg-nats-bridge"]
