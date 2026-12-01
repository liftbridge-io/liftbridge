FROM golang:1.27-alpine as build-base

ARG VERSION=dev
ARG TARGETOS=linux
ARG TARGETARCH=amd64

RUN apk update && apk upgrade && \
    apk add --no-cache bash git openssh make

WORKDIR /workspace
COPY go.mod go.sum ./
COPY client/go.mod client/go.sum ./client/
RUN go mod download

COPY . .

ENV CGO_ENABLED=0
RUN go build -mod=readonly \
    -ldflags "-s -w -X github.com/liftbridge-io/liftbridge/server.Version=${VERSION}" \
    -o liftbridge

FROM alpine:latest
RUN addgroup -g 1001 -S liftbridge && adduser -u 1001 -S liftbridge -G liftbridge
# The data directory must exist and belong to the liftbridge user before it's
# declared a volume: otherwise Docker creates it owned by root.
RUN mkdir -p /tmp/liftbridge/liftbridge-default && chown -R liftbridge:liftbridge /tmp/liftbridge
COPY --chown=liftbridge:liftbridge --from=build-base /workspace/liftbridge /usr/local/bin/liftbridge
EXPOSE 9292
VOLUME "/tmp/liftbridge/liftbridge-default"
ENTRYPOINT ["liftbridge"]
USER liftbridge
