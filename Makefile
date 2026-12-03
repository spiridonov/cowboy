.PHONY: build generate cowboy clean lint format test

DONT_FIND := -name .git -prune -o -name .cache -prune -o -name .pkg -prune -o

GO_BUILD_ENV := GOAMD64=v2

# Lint, static checks, vuln checks
lint:
	go fmt ./...
	go vet ./...
	staticcheck ./...
	govulncheck ./...

# Builds all artifacts
build:
	$(GO_BUILD_ENV) go build ./...

test:
	go test ./... -race

# Generates protos and go:generate
generate:
	@echo "Generating proto files..."
	protoc --proto_path=. \
		--go_out=. \
		--go_opt=paths=source_relative \
		--go-vtproto_out=. \
		--go-vtproto_opt=features=marshal+unmarshal+size \
		--go-vtproto_opt=paths=source_relative \
		./pkg/corepb/*.proto

	@echo "Generating Monstera stubs and adapters implementations..."
	cd ./pkg/coreapis; go tool github.com/evrblk/monstera/cmd/monstera code generate

	@echo "Generating Marshal/Unmarshal implementations..."
	go tool github.com/evrblk/yellowstone-common/codegen/genmarshal -dir ./pkg/corepb -output ./pkg/corepb/marshal_gen.go

cowboy: build
	$(GO_BUILD_ENV) go build -o ./cmd/cowboy/cowboy ./cmd/cowboy

format:
	find . $(DONT_FIND) -name '*.pb.go' \
		-type f -name '*.go' -exec gofmt -w -s {} \;
	find . $(DONT_FIND) -name '*.pb.go' \
		-type f -name '*.go' -exec goimports -w -local github.com/spiridonov/cowboy {} \;

clean:
	rm -rf cmd/cowboy/cowboy
	rm -rf ./data
	rm -rf ./tools/dev/debug-cluster/.data
	go clean ./...
