
.RECIPEPREFIX := >

ENV_FILE := .env.docker
COMPOSE := docker compose --env-file $(ENV_FILE)

.PHONY: up down build restart logs ps config

$(ENV_FILE):
> @set -eu; umask 077; \
> root_password=$$(od -An -N24 -tx1 /dev/urandom | tr -d ' \n'); \
> app_password=$$(od -An -N24 -tx1 /dev/urandom | tr -d ' \n'); \
> printf 'DOCKER_MYSQL_ROOT_PASSWORD=%s\nDOCKER_DB_PASSWORD=%s\n' \
> "$$root_password" "$$app_password" > $(ENV_FILE)

up: $(ENV_FILE)
> $(COMPOSE) up --build -d

down: $(ENV_FILE)
> $(COMPOSE) down

build: $(ENV_FILE)
> $(COMPOSE) build

restart: $(ENV_FILE)
> $(COMPOSE) restart

logs: $(ENV_FILE)
> $(COMPOSE) logs -f

ps: $(ENV_FILE)
> $(COMPOSE) ps

config: $(ENV_FILE)
> $(COMPOSE) config --quiet
