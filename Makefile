.PHONY: build release test clean install help release-jemalloc build-jemalloc docker docker_base docker_base_multiarch docker_no_cache

# Default target
help:
	@echo "Available targets:"
	@echo "  build              - Build debug version"
	@echo "  release            - Build release version (system allocator)"
	@echo "  build-jemalloc     - Build debug version with jemalloc"
	@echo "  release-jemalloc   - Build release version with jemalloc (recommended)"
	@echo "  test               - Run tests"
	@echo "  clean              - Clean build artifacts"
	@echo "  install            - Install to /usr/local/bin"
	@echo "  docker_base        - Build Docker base image (local, single arch)"
	@echo "  docker             - Build Docker  image (remote, cache enabled, single)"
	@echo "  help               - Show this help"

docker_base:
	@echo "Building Docker base image for compactor"
	@if ! docker buildx inspect remote-ssh >/dev/null 2>&1; then \
		echo "Creating remote-ssh builder..."; \
		docker buildx create --name remote-ssh --driver docker-container --platform linux/amd64 ssh://$(REMOTE_HOST) --use; \
	else \
		echo "Remote-ssh builder already exists, removing and recreating..."; \
	fi
	docker buildx build --platform linux/amd64 --builder remote-ssh --push -t registry.pdmfc.com/it6/pdm/6gstdm/compactor:base -f Dockerfile.base .

build:
	cargo build

build-jemalloc:
	cargo build --features jemalloc

release:
	cargo build --release

release-jemalloc:
	cargo build --release --features jemalloc

test:
	cargo test

clean:
	cargo clean
	rm -rf test-data test-config.toml

install: release
	sudo cp target/release/compactor /usr/local/bin/
	@echo "Compactor installed to /usr/local/bin/compactor"

# Quick functional test
run-test: release
	./test.sh

# Check code formatting and linting
lint:
	cargo fmt --check
	cargo clippy -- -D warnings

# Format code
format:
	cargo fmt

# Generate documentation
docs:
	cargo doc --open

# Build multi-architecture Docker images
docker: 
	$(eval BRANCH := $(shell git branch --show-current))
	$(eval COMMIT_SHORT := $(shell git rev-parse --short HEAD))
	$(eval REMOTE_HOST := $(or $(DOCKER_REMOTE_HOST),it6docker01))
	@echo "Building Docker image for branch: $(BRANCH)"
	@echo "Setting up remote builder via SSH to $(REMOTE_HOST)..."
	
	# Remove existing builder if it exists and recreate
	@if ! docker buildx inspect remote-ssh >/dev/null 2>&1; then \
		echo "Creating remote-ssh builder..."; \
		docker buildx create --name remote-ssh --driver docker-container --platform linux/amd64 ssh://$(REMOTE_HOST) --use; \
	else \
		echo "Remote-ssh builder already exists, removing and recreating..."; \
	fi
	
	@echo "Testing connection to remote builder..."
	docker buildx inspect remote-ssh --bootstrap
	
	docker buildx build --platform linux/amd64 --builder remote-ssh --push -t registry.pdmfc.com/it6/pdm/6gstdm/compactor:$(BRANCH) -f Dockerfile .

	@echo "Creating additional tags for multi-arch image..."
	docker buildx imagetools create --tag registry.pdmfc.com/it6/pdm/6gstdm/compactor:latest registry.pdmfc.com/it6/pdm/6gstdm/compactor:$(BRANCH)
	docker buildx imagetools create --tag registry.pdmfc.com/it6/pdm/6gstdm/compactor:$(COMMIT_SHORT) registry.pdmfc.com/it6/pdm/6gstdm/compactor:$(BRANCH)

	@echo "Docker image built: registry.pdmfc.com/it6/pdm/6gstdm/compactor:$(BRANCH)"

	if [ "$(BRANCH)" = "dev" ]; then \
		docker buildx imagetools create --tag registry.pdmfc.com/it6/pdm/6gstdm/compactor:latest registry.pdmfc.com/it6/pdm/6gstdm/compactor:$(BRANCH); \
	fi

	if [ "$(BRANCH)" = "main" ]; then \
		docker buildx imagetools create --tag registry.pdmfc.com/it6/pdm/6gstdm/compactor:stable registry.pdmfc.com/it6/pdm/6gstdm/compactor:$(BRANCH); \
	fi
