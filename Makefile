KIND_CLUSTER_NAME=kind
KIND_KUBECONFIG:=~/.kube/kind-config-$(KIND_CLUSTER_NAME)

.PHONY: compose-up
compose-up:
	cd docker/dev-cluster/; docker-compose up --build

.PHONY: compose-down
compose-down:
	cd docker/dev-cluster/; docker-compose down --rmi local

.PHONY: push-k8s-image
push-k8s-image:
	skaffold run -p deploy-k8s-image

.PHONY: kind-up
kind-up:
	kind create cluster --config k8s/dev/kind.yaml --name=$(KIND_CLUSTER_NAME)

.PHONY: kind-down
kind-down:
	kind delete cluster --name=$(KIND_CLUSTER_NAME)

.PHONY: kind-apply
kind-apply:
	KUBECONFIG=$(KIND_KUBECONFIG) skaffold dev -p dev

.PHONY: kind-export
kind-export:
	echo export KUBECONFIG="$$(kind get kubeconfig-path --name="$(KIND_CLUSTER_NAME)")"

build: liftbridge
liftbridge:
	CGO_ENABLED=0 go build -mod=readonly -o liftbridge

# Installs the liftbridge binary into $(go env GOPATH)/bin (or GOBIN). Use this
# instead of `go install github.com/liftbridge-io/liftbridge@...`, which Go
# refuses because go.mod points the client module at ./client.
.PHONY: install
install:
	CGO_ENABLED=0 go install -mod=readonly .

# The Go client and generated API code are a separate module (client/): test
# it on its own. Its tests bind localhost:9292; don't run them alongside the
# server tests.
.PHONY: test-client
test-client:
	cd client && go test -race ./...

# Regenerates the Go (client/api) and Python (api/py) code from api/api.proto.
.PHONY: api
api:
	$(MAKE) -C api all

build-dev: liftbridge-dev
liftbridge-dev:
	CGO_ENABLED=1 go build -tags netgo -ldflags '-extldflags "-static"' -mod=readonly -o liftbridge-dev

.PHONY: clean
clean:
	rm -f liftbridge
	rm -f liftbridge-dev


