# Generates the Go (../client/api) and Python (py/) code from api.proto, and
# checks the API with buf. The generator versions are pinned: regenerating must
# reproduce the committed code byte for byte (CI checks this).
#
# Needs:
#   - protoc $(PROTOC_VERSION) on PATH (https://github.com/protocolbuffers/protobuf/releases);
#   - the Go plugins: make install-tools (into GOBIN, added to PATH below);
#   - for py: Python with grpcio-tools==$(GRPCIO_TOOLS_VERSION), e.g. in a
#     virtualenv: pip install grpcio-tools==$(GRPCIO_TOOLS_VERSION)
#     (it bundles its own protoc for the Python code).

PROTOC_VERSION := 33.2
PROTOC_GEN_GO_VERSION := v1.36.11
PROTOC_GEN_GO_GRPC_VERSION := v1.6.0
GRPCIO_TOOLS_VERSION := 1.86.0
BUF_VERSION := 1.47.2

PYTHON ?= python3

GOBIN := $(shell go env GOBIN)
ifeq ($(GOBIN),)
GOBIN := $(shell go env GOPATH)/bin
endif

UNAME_OS := $(shell uname -s)
UNAME_ARCH := $(shell uname -m)
CACHE := $(HOME)/.cache/liftbridge/$(UNAME_OS)/$(UNAME_ARCH)
CACHE_BIN := $(CACHE)/bin
BUF_BIN := $(CACHE_BIN)/buf
BUF := $(CACHE)/versions/buf/$(BUF_VERSION)

export PATH := $(GOBIN):$(PATH)

# Ref the breaking-change check compares against (CI runs buf directly: see
# .github/workflows/test.yml).
BREAKING_AGAINST ?= master

.PHONY: all
all: go py

.PHONY: go
go: check-protoc
	protoc --go_out=../client/api --go_opt=paths=source_relative \
	       --go-grpc_out=../client/api --go-grpc_opt=paths=source_relative \
	       api.proto

.PHONY: py
py:
	$(PYTHON) -c 'import grpc_tools, sys; from importlib.metadata import version; v = version("grpcio-tools"); sys.exit(0 if v == "$(GRPCIO_TOOLS_VERSION)" else "grpcio-tools $(GRPCIO_TOOLS_VERSION) required, found " + v)'
	$(PYTHON) -m grpc_tools.protoc -I. --python_out=py --grpc_python_out=py api.proto

.PHONY: check-protoc
check-protoc:
	@protoc --version | grep -qx "libprotoc $(PROTOC_VERSION)" || \
		{ echo "protoc $(PROTOC_VERSION) required, found: $$(protoc --version)" >&2; exit 1; }

.PHONY: install-tools
install-tools:
	go install google.golang.org/protobuf/cmd/protoc-gen-go@$(PROTOC_GEN_GO_VERSION)
	go install google.golang.org/grpc/cmd/protoc-gen-go-grpc@$(PROTOC_GEN_GO_GRPC_VERSION)

$(BUF):
	@rm -f $(BUF_BIN)
	@mkdir -p $(CACHE_BIN)
	curl -sSLf \
		"https://github.com/bufbuild/buf/releases/download/v$(BUF_VERSION)/buf-$(UNAME_OS)-$(UNAME_ARCH)" \
		-o "$(BUF_BIN)"
	chmod +x "$(BUF_BIN)"
	@rm -rf $(dir $(BUF))
	@mkdir -p $(dir $(BUF))
	@touch $(BUF)

.PHONY: check
check: $(BUF)
	cd .. && $(BUF_BIN) lint api
	cd .. && $(BUF_BIN) breaking api --against '.git#ref=$(BREAKING_AGAINST),subdir=api'
