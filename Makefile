COMPOSE := podman-compose
COMPOSE_FILE := compose.yaml
PUBSUB_BINARY := bin/nats-playground
REQUESTREPLY_BINARY := bin/requestreply
PULLCONSUMER_BINARY := bin/pullconsumer
PULLCONSUMER_ASYNC_BINARY := bin/pullconsumer-async
PULLCONSUMER_JAVA_DIR := pullconsumer-java
PULLCONSUMER_JAVA_IMAGE := gradle:8.7-jdk21

.PHONY: up down build-pubsub build-requestreply build-pullconsumer build-pullconsumer-async build-pullconsumer-java build compose-build logs restart clean

up:
	$(COMPOSE) -f $(COMPOSE_FILE) up -d --build

down:
	$(COMPOSE) -f $(COMPOSE_FILE) down

logs:
	$(COMPOSE) -f $(COMPOSE_FILE) logs -f

build-pubsub:
	go build -o $(PUBSUB_BINARY) ./pubsub

build-requestreply:
	go build -o $(REQUESTREPLY_BINARY) ./requestreply

build-pullconsumer:
	go build -o $(PULLCONSUMER_BINARY) ./pullconsumer

build-pullconsumer-async:
	go build -o $(PULLCONSUMER_ASYNC_BINARY) ./pullconsumer-async

build-pullconsumer-java:
	podman run --rm --userns=keep-id -e PULLCONSUMER_JAVA_BUILD_DIR=/workspace/$(PULLCONSUMER_JAVA_DIR)/build-java -e GRADLE_USER_HOME=/tmp/gradle-home -v "$$(pwd):/workspace" -w /workspace/$(PULLCONSUMER_JAVA_DIR) $(PULLCONSUMER_JAVA_IMAGE) gradle --no-daemon --project-cache-dir /tmp/gradle-project-cache installDist

build: build-pubsub build-requestreply build-pullconsumer build-pullconsumer-async build-pullconsumer-java

compose-build:
	$(COMPOSE) -f $(COMPOSE_FILE) build

clean:
	rm -rf bin $(PULLCONSUMER_JAVA_DIR)/build $(PULLCONSUMER_JAVA_DIR)/.gradle

restart: down up
