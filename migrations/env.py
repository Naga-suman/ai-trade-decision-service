"""Alembic environment. URL: -x dburl=..., config.attributes['dburl'], or settings (sync driver)."""

from __future__ import annotations

from logging.config import fileConfig

from alembic import context
from sqlalchemy import engine_from_config, pool

from app.config import get_settings
from app.db import SCHEMA
from app.models import Base

config = context.config
if config.config_file_name is not None and not config.attributes.get("dburl"):
    fileConfig(config.config_file_name, disable_existing_loggers=False)

db_url = (
    config.attributes.get("dburl") or context.get_x_argument(as_dictionary=True).get("dburl") or get_settings().sync_database_url
)
config.set_main_option("sqlalchemy.url", db_url.replace("+asyncpg", "+psycopg2").replace("%", "%%"))
target_metadata = Base.metadata

is_postgres = config.get_main_option("sqlalchemy.url").startswith("postgres")
version_table_schema = SCHEMA if is_postgres else None


def migrate() -> None:
    with context.begin_transaction():
        if is_postgres:
            context.execute(f"CREATE SCHEMA IF NOT EXISTS {SCHEMA}")
            # LOCAL: undone at commit, so a pooled server connection never keeps it.
            context.execute(f"SET LOCAL search_path TO {SCHEMA}")
        context.run_migrations()


def run_migrations_offline() -> None:
    context.configure(
        url=config.get_main_option("sqlalchemy.url"), target_metadata=target_metadata, literal_binds=True,
        version_table_schema=version_table_schema,
    )
    migrate()


def run_migrations_online() -> None:
    connectable = engine_from_config(
        config.get_section(config.config_ini_section, {}), prefix="sqlalchemy.", poolclass=pool.NullPool
    )
    with connectable.connect() as connection:
        context.configure(
            connection=connection,
            target_metadata=target_metadata,
            render_as_batch=True,
            version_table_schema=version_table_schema,
        )
        migrate()


if context.is_offline_mode():
    run_migrations_offline()
else:
    run_migrations_online()
