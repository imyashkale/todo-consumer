IMAGE ?= todo-consumer:latest
NAMESPACE ?= consumer
KAFKA_NAMESPACE ?= kafka
GROUP ?= todo-consumer

.PHONY: build deploy redeploy logs lag undeploy

# Build locally, then load into minikube (the node runs containerd, not docker)
build:
	docker build -t $(IMAGE) .
	minikube image load --overwrite=true $(IMAGE)

# Single command for first install and every update: build, apply, roll out.
# The tag stays :latest, so force a restart to pick up the fresh image.
deploy: build
	kubectl apply -f k8s/namespace.yaml
	kubectl apply -f k8s/deployment.yaml
	kubectl -n $(NAMESPACE) rollout restart deployment/todo-consumer
	kubectl -n $(NAMESPACE) rollout status deployment/todo-consumer --timeout=120s

# Kept as an alias of deploy
redeploy: deploy

logs:
	kubectl -n $(NAMESPACE) logs -f deployment/todo-consumer

# Show the group's committed offsets and lag per partition
lag:
	kubectl -n $(KAFKA_NAMESPACE) exec -it cluster-dual-role-0 -- \
		bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --group $(GROUP)

undeploy:
	kubectl delete -f k8s/deployment.yaml --ignore-not-found
