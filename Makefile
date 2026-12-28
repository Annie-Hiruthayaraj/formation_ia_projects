.PHONY: help install db-up db-down db-status migration migrate bronze bronze-check report notebook

# Le fichier compose est dans .docker/ (projet compose "docker", conteneur docker-db-1).
COMPOSE := docker compose -f .docker/docker-compose.yml
# .env est optionnel : sans lui, les valeurs par défaut DB_* de .docker s'appliquent.
UV_RUN := uv run $(if $(wildcard .env),--env-file .env)
PKG := prepa_ia_sprint1.bronze

help:
	@echo 'install | db-up | db-down | db-status | migration m="..." | migrate | bronze | bronze-check | report | notebook'

install:
	uv sync

db-up:
	$(COMPOSE) up -d db

db-down:
	$(COMPOSE) down

db-status:
	$(COMPOSE) ps

migration:
	@test -n "$(m)" || (echo 'Usage: make migration m="description"'; exit 1)
	$(UV_RUN) alembic revision --autogenerate -m "$(m)"

migrate:
	$(UV_RUN) alembic upgrade head

# Chaque exécution crée un nouveau lot (nouveau batch_id) : ne pas relancer sans raison.
bronze:
	$(UV_RUN) python -m $(PKG).ingest

bronze-check:
	$(UV_RUN) python -m $(PKG).ingest --check

# Rapport du dernier lot ; pour un lot précis : make report b=<batch_id>
report:
	$(UV_RUN) python -m $(PKG).report $(if $(b),--batch-id $(b))

notebook:
	$(UV_RUN) jupyter lab
