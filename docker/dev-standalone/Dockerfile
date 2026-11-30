FROM golang:1.27-alpine as build-base

RUN go install github.com/liftbridge-io/liftbridge@master

FROM alpine:latest
COPY --from=build-base /go/bin/liftbridge /usr/local/bin/liftbridge

EXPOSE 9292

VOLUME "/tmp/liftbridge/liftbridge-default"

COPY docker/dev-standalone/liftbridge.yaml liftbridge.yaml

ENTRYPOINT ["liftbridge", "-c", "liftbridge.yaml"]
