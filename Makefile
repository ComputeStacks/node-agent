.PHONY: help build-container build-gateway-image

help: ## Help
	@awk 'BEGIN {FS = ":.*?## "} /^[a-zA-Z_-]+:.*?## / {printf "\033[36m%-30s\033[0m %s\n", $$1, $$2}' $(MAKEFILE_LIST)

.DEFAULT_GOAL := help

build-container: ## Build container
	docker build -t ghcr.io/computestacks/node-agent:latest .

build-gateway-image: ## Build the cs-gateway container image
	docker build -f Dockerfile.gateway -t ghcr.io/computestacks/fleet-gateway:dev .
