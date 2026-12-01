# Standalone Docker Image

> **WARNING**: This container is intended for testing and/or development
> purposes!

A single Liftbridge node built from your checkout (run the build from the
repository root). NATS runs inside Liftbridge and
isn't exposed: clients use the Liftbridge API on port 9292.

## Usage

```
$ docker build -f docker/dev-standalone/Dockerfile -t liftbridge-standalone-dev .
$ docker run -d --name=liftbridge-main -p 9292:9292 liftbridge-standalone-dev
```

To advertise a host other than localhost to clients:

```
docker run -d --name=liftbridge-main -p 9292:9292 -e LIFTBRIDGE_HOST=registry liftbridge-standalone-dev
```

### Volume

Optionally you can specify the mount point with:

```--volume=/tmp/host/liftbridge:/tmp/liftbridge/liftbridge-default```

### Ports

- 9292 for clients.

For a multi-node cluster, see `docker/dev-cluster`.
