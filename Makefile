.PHONY: help start stop restart logs setup-streams test-events clean ps health

help: ## Show this help message
	@echo "RABBIT Event Bus (NATS) - Available commands:"
	@echo ""
	@grep -E '^[a-zA-Z_-]+:.*?## .*$$' $(MAKEFILE_LIST) | sort | awk 'BEGIN {FS = ":.*?## "}; {printf "  \033[36m%-20s\033[0m %s\n", $$1, $$2}'
	@echo ""

start: ## Start NATS cluster with Docker Compose
	@echo "Starting NATS cluster..."
	docker-compose up -d
	@echo "Waiting for NATS to be ready..."
	@sleep 5
	@echo "NATS cluster started!"
	@echo ""
	@echo "NATS endpoints:"
	@echo "  - Node 1: nats://localhost:4222 (monitoring: http://localhost:8222)"
	@echo "  - Node 2: nats://localhost:4223 (monitoring: http://localhost:8223)"
	@echo "  - Node 3: nats://localhost:4224 (monitoring: http://localhost:8224)"
	@echo "  - Prometheus: http://localhost:9090"
	@echo "  - Grafana: http://localhost:3000 (admin/admin)"

stop: ## Stop NATS cluster
	@echo "Stopping NATS cluster..."
	docker-compose down
	@echo "NATS cluster stopped!"

restart: stop start ## Restart NATS cluster

logs: ## Show NATS logs (all nodes)
	docker-compose logs -f

logs-nats1: ## Show logs for NATS node 1
	docker-compose logs -f nats1

logs-nats2: ## Show logs for NATS node 2
	docker-compose logs -f nats2

logs-nats3: ## Show logs for NATS node 3
	docker-compose logs -f nats3

ps: ## Show running containers
	docker-compose ps

health: ## Check health of all NATS nodes
	@echo "Checking NATS cluster health..."
	@echo ""
	@echo "Node 1:"
	@curl -s http://localhost:8222/healthz || echo "Node 1 DOWN"
	@echo ""
	@echo "Node 2:"
	@curl -s http://localhost:8223/healthz || echo "Node 2 DOWN"
	@echo ""
	@echo "Node 3:"
	@curl -s http://localhost:8224/healthz || echo "Node 3 DOWN"
	@echo ""

setup-streams: ## Setup JetStream streams
	@echo "Setting up JetStream streams..."
	@chmod +x scripts/setup-streams.sh
	@./scripts/setup-streams.sh
	@echo "JetStream streams setup complete!"

test-events: ## Run event bus tests
	@echo "Testing event bus..."
	@chmod +x scripts/test-events.sh
	@./scripts/test-events.sh
	@echo "Event bus tests complete!"

clean: ## Stop and remove all containers, networks, and volumes
	@echo "Cleaning up..."
	docker-compose down -v
	rm -rf data/ logs/
	@echo "Cleanup complete!"

shell-nats1: ## Open shell in NATS node 1 container
	docker-compose exec nats1 sh

shell-nats2: ## Open shell in NATS node 2 container
	docker-compose exec nats2 sh

shell-nats3: ## Open shell in NATS node 3 container
	docker-compose exec nats3 sh

stats: ## Show NATS server statistics
	@echo "NATS Server Statistics:"
	@echo ""
	@curl -s http://localhost:8222/varz | jq '.mem, .connections, .in_msgs, .out_msgs' || echo "jq not installed or NATS not running"

monitor: ## Open monitoring dashboard in browser
	@echo "Opening monitoring dashboards..."
	@open http://localhost:8222 || xdg-open http://localhost:8222 || echo "Please open http://localhost:8222 in your browser"
	@open http://localhost:9090 || xdg-open http://localhost:9090 || echo "Please open http://localhost:9090 in your browser"
	@open http://localhost:3000 || xdg-open http://localhost:3000 || echo "Please open http://localhost:3000 in your browser"
