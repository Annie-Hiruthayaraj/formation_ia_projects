"""Environnement Alembic : seule Alembic applique le schéma de la base."""

from logging.config import fileConfig

from sqlalchemy import Connection, create_engine, pool

from alembic import context
from prepa_ia_sprint1.bronze.models import BRONZE_SCHEMA, Base
from prepa_ia_sprint1.db import database_url

config = context.config
if config.config_file_name is not None:
    fileConfig(config.config_file_name)

target_metadata = Base.metadata
MANAGED_SCHEMAS = {BRONZE_SCHEMA}


def include_name(name: str | None, type_: str, parent_names: dict) -> bool:
    """Limite l'autogénération aux schémas gérés ici."""
    if type_ == "schema":
        return name in MANAGED_SCHEMAS
    return True


def _configure(connection: Connection) -> None:
    context.configure(
        connection=connection,
        target_metadata=target_metadata,
        include_schemas=True,
        include_name=include_name,
        compare_type=True,
    )


def run_migrations_offline() -> None:
    """Génère le SQL sans connexion (``alembic upgrade head --sql``)."""
    url = database_url()
    context.configure(
        url=url if isinstance(url, str) else url.render_as_string(hide_password=False),
        target_metadata=target_metadata,
        literal_binds=True,
        dialect_opts={"paramstyle": "named"},
        include_schemas=True,
        include_name=include_name,
    )
    with context.begin_transaction():
        context.run_migrations()


def run_migrations_online() -> None:
    # Connexion fournie par l'appelant (ex. test dans une transaction annulée).
    if (connection := config.attributes.get("connection")) is not None:
        _configure(connection)
        with context.begin_transaction():
            context.run_migrations()
        return

    engine = create_engine(database_url(), poolclass=pool.NullPool)
    with engine.connect() as connection:
        _configure(connection)
        with context.begin_transaction():
            context.run_migrations()


if context.is_offline_mode():
    run_migrations_offline()
else:
    run_migrations_online()
