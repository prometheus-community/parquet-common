GOARCH := $(if $(GOARCH),$(GOARCH),amd64)
GO=CGO_ENABLED=1 GOOS=$(GOOS) GOARCH=$(GOARCH) GO111MODULE=on go
GOTEST=CGO_ENABLED=1 GO111MODULE=on go test -p=1 -parallel=1 # go race detector requires cgo
GOBUILD=$(GO) build -ldflags '$(LDFLAGS)'

test-short:
	$(GOTEST) -race -short -timeout 600s -v -count=1 ./...

test-short-no-race:
	$(GOTEST) -short -timeout 600s -v -count=1 ./...

all-tests-with-coverage:
	$(GOTEST) -timeout 600s -v -count=1 -cover -coverprofile=coverage.txt ./...

bench-select:
	$(GOTEST) -bench=BenchmarkSelect -run='^$$' ./queryable/... -benchtime=1s -count=1

lint:
	golangci-lint -c .golangci.yml run --fix
