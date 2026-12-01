# Build from the repository root: docker build -f docker/dev-standalone/Dockerfile .
FROM golang:1.27-alpine as build-base
WORKDIR /workspace
COPY go.mod go.sum ./
COPY client/go.mod client/go.sum ./client/
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 go build -mod=readonly -o liftbridge

FROM alpine:latest
COPY --from=build-base /workspace/liftbridge /usr/local/bin/liftbridge

EXPOSE 9292

VOLUME "/tmp/liftbridge/liftbridge-default"

COPY docker/dev-standalone/liftbridge.yaml liftbridge.yaml

ENTRYPOINT ["liftbridge", "-c", "liftbridge.yaml"]
