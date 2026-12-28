"""Connexion PostgreSQL partagée par Alembic et l'ingestion."""

import os

from sqlalchemy import Engine, create_engine
from sqlalchemy.engine import URL


def database_url() -> str | URL:
    """``DATABASE_URL`` si défini, sinon les variables ``DB_*`` de ``.docker``."""
    if url := os.environ.get("DATABASE_URL"):
        return url
    return URL.create(
        "postgresql+psycopg",
        username=os.environ.get("DB_USER", "dbuser"),
        password=os.environ.get("DB_PASSWORD", "dbpassword"),
        host=os.environ.get("DB_HOST", "localhost"),
        port=int(os.environ.get("DB_PORT", "5432")),
        database=os.environ.get("DB_NAME", "db"),
    )


def make_engine(**kwargs: object) -> Engine:
    return create_engine(database_url(), **kwargs)
