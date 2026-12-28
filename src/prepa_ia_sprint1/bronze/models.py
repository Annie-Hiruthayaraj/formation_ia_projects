"""Modèles SQLAlchemy 2.x de la couche Bronze.

Bronze conserve les sources telles qu'elles arrivent. Pour chaque colonne lue :

- ``<nom>``              TEXT          valeur brute (NULL si absente) ;
- ``<nom>__orthogonal``  TEXT NOT NULL famille inférée : int, float, bool, text ;
- ``<nom>__semantic``    TEXT NOT NULL catégorie inférée : IDENTIFIER, NUMBER,
                                       DATETIME, CATEGORIAL, FREE_TEXT, UNKNOWN
                                       (voir ``infer.py`` ; même paire sur toutes les
                                       lignes d'une colonne).

Chaque table d'enregistrements porte aussi les colonnes techniques
``batch_id`` (FK vers ``bronze.ingestion_batch``), ``source_record_index``,
``row_checksum`` (SHA-256 hexadécimal) et ``completeness_ratio``, avec la clé
primaire composée ``(batch_id, source_record_index)``.

Les noms de colonnes sources viennent de l'inventaire validé (notebook
``01_bronze.ipynb``). Aucun nom n'est inventé ; une collision avec un nom technique
ou un nom dérivé lève ``ValueError`` à l'import.

Le schéma est appliqué uniquement par Alembic (``migrations/``) : ne jamais appeler
``Base.metadata.create_all()``.
"""

import uuid
from collections.abc import Mapping
from datetime import datetime
from decimal import Decimal
from enum import StrEnum
from typing import Any, Final

from sqlalchemy import (
    CHAR,
    CheckConstraint,
    DateTime,
    ForeignKey,
    Integer,
    MetaData,
    Numeric,
    PrimaryKeyConstraint,
    Text,
    Uuid,
    text,
)
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column

BRONZE_SCHEMA: Final = "bronze"

ORTHOGONAL_SUFFIX: Final = "__orthogonal"
SEMANTIC_SUFFIX: Final = "__semantic"
DERIVED_SUFFIXES: Final = (ORTHOGONAL_SUFFIX, SEMANTIC_SUFFIX)

# Colonnes techniques communes aux tables d'enregistrements.
TECHNICAL_COLUMNS: Final = frozenset(
    {"batch_id", "source_record_index", "row_checksum", "completeness_ratio"}
)
# Attributs réservés par le déclaratif SQLAlchemy : un nom source identique
# masquerait l'attribut de classe.
RESERVED_ATTRIBUTES: Final = frozenset({"metadata", "registry", "type_annotation_map"})
POSTGRES_MAX_IDENTIFIER: Final = 63

# Inventaire validé : en-têtes CSV et listes de colonnes des INSERT de machine.sql.
SOURCE_COLUMNS: Final[Mapping[str, tuple[str, ...]]] = {
    "telemetry": (
        "machine_id",
        "timestamp",
        "temperature_c",
        "pressure_bar",
        "voltage_mean_v",
        "rotation_mean_rpm",
        "pieces_produced",
    ),
    "releves_incidents": (
        "incident_id",
        "date",
        "time",
        "operator_name",
        "machine_id",
        "severity",
        "operator_badge",
        "comment",
        "shift",
        "type_surchauffe",
        "type_baisse_pression",
        "type_vibration",
        "type_bruit_mecanique",
        "type_surconsommation",
        "type_blocage_mecanique",
        "type_alarme_capteur",
        "type_arret_urgence",
        "type_defaut_qualite",
    ),
    "machine": (
        "machine_code",
        "commissioning_date",
        "max_daily_capacity",
        "max_hourly_capacity_pieces",
        "model",
        "production_line",
        "location",
        "criticality",
    ),
    "maintenance": (
        "maintenance_id",
        "machine_code",
        "maintenance_at",
        "maintenance_type",
        "action_type",
        "component",
        "description",
        "related_incident_id",
        "duration_hours",
    ),
}


def derived_column_names(source_column: str) -> tuple[str, str, str]:
    """Les trois colonnes Bronze générées pour une colonne source."""
    return (
        source_column,
        source_column + ORTHOGONAL_SUFFIX,
        source_column + SEMANTIC_SUFFIX,
    )


def validate_source_columns(table: str, columns: tuple[str, ...]) -> None:
    """Refuse doublons, collisions avec les noms techniques et noms trop longs."""
    errors: list[str] = []
    seen: set[str] = set()
    for column in columns:
        if column in seen:
            errors.append(f"{column!r} en double")
        seen.add(column)
        if column in TECHNICAL_COLUMNS:
            errors.append(f"{column!r} entre en collision avec une colonne technique")
        if column in RESERVED_ATTRIBUTES or column.startswith("_"):
            errors.append(f"{column!r} est réservé par SQLAlchemy")
        if column.endswith(DERIVED_SUFFIXES):
            errors.append(f"{column!r} porte un suffixe réservé {DERIVED_SUFFIXES}")
        for name in derived_column_names(column):
            if len(name.encode()) > POSTGRES_MAX_IDENTIFIER:
                errors.append(f"{name!r} dépasse {POSTGRES_MAX_IDENTIFIER} octets")
    generated = [name for column in columns for name in derived_column_names(column)]
    clashes = {name for name in generated if generated.count(name) > 1}
    if clashes:
        errors.append(f"noms générés en collision : {sorted(clashes)}")
    if errors:
        raise ValueError(f"bronze.{table} : " + " ; ".join(errors))


class Base(DeclarativeBase):
    metadata = MetaData(
        schema=BRONZE_SCHEMA,
        naming_convention={
            "pk": "pk_%(table_name)s",
            "fk": "fk_%(table_name)s_%(column_0_name)s_%(referred_table_name)s",
            "ck": "ck_%(table_name)s_%(constraint_name)s",
            "ix": "ix_%(table_name)s_%(column_0_N_name)s",
            "uq": "uq_%(table_name)s_%(column_0_N_name)s",
        },
    )


class BatchStatus(StrEnum):
    RUNNING = "RUNNING"
    SUCCEEDED = "SUCCEEDED"
    PARTIAL = "PARTIAL"
    FAILED = "FAILED"


class IngestionBatch(Base):
    """Registre d'une exécution d'ingestion : un ``batch_id`` pour toutes les structures.

    ``sources_summary`` contient, par structure (table Bronze), le fichier source, le
    début, la fin, la durée et les compteurs (lues, insérées, en erreur).
    """

    __tablename__ = "ingestion_batch"
    __table_args__ = (
        CheckConstraint(
            "status IN (" + ", ".join(f"'{s}'" for s in BatchStatus) + ")", name="status"
        ),
        CheckConstraint(
            "total_duration IS NULL OR total_duration >= 0", name="total_duration"
        ),
        CheckConstraint(
            "(status = 'RUNNING') = (ended_at IS NULL)", name="ended_at_iff_finished"
        ),
    )

    # uuid4() généré une seule fois par exécution, côté Python.
    batch_id: Mapped[uuid.UUID] = mapped_column(Uuid, primary_key=True)
    status: Mapped[str] = mapped_column(Text)
    started_at: Mapped[datetime] = mapped_column(DateTime(timezone=True))
    ended_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    total_duration: Mapped[Decimal | None] = mapped_column(Numeric(12, 3))  # secondes
    sources_summary: Mapped[dict[str, Any]] = mapped_column(
        JSONB, server_default=text("'{}'::jsonb")
    )


class BronzeRecord(Base):
    """Base abstraite des tables d'enregistrements : colonnes techniques communes.

    Les colonnes sources sont ajoutées par ``_record_model`` : elles ne sont pas
    visibles du vérificateur de types et se lisent avec ``getattr``.
    """

    __abstract__ = True

    batch_id: Mapped[uuid.UUID] = mapped_column(
        Uuid, ForeignKey(IngestionBatch.batch_id, ondelete="RESTRICT"), sort_order=-2
    )
    source_record_index: Mapped[int] = mapped_column(Integer, sort_order=-1)
    row_checksum: Mapped[str] = mapped_column(CHAR(64))
    completeness_ratio: Mapped[Decimal] = mapped_column(Numeric(6, 5))


def _record_model(class_name: str, table: str) -> type[BronzeRecord]:
    columns = SOURCE_COLUMNS[table]
    validate_source_columns(table, columns)
    namespace: dict[str, object] = {
        "__tablename__": table,
        "__table_args__": (
            PrimaryKeyConstraint("batch_id", "source_record_index"),
            CheckConstraint("source_record_index >= 1", name="source_record_index"),
            CheckConstraint(
                "completeness_ratio BETWEEN 0 AND 1", name="completeness_ratio"
            ),
            CheckConstraint("row_checksum ~ '^[0-9a-f]{64}$'", name="row_checksum"),
        ),
        "__module__": __name__,
        "__doc__": f"Enregistrements bruts de bronze.{table}.",
    }
    for column in columns:
        raw, orthogonal, semantic = derived_column_names(column)
        namespace[raw] = mapped_column(Text, nullable=True)
        namespace[orthogonal] = mapped_column(Text, nullable=False)
        namespace[semantic] = mapped_column(Text, nullable=False)
    return type(class_name, (BronzeRecord,), namespace)


Telemetry = _record_model("Telemetry", "telemetry")
ReleveIncident = _record_model("ReleveIncident", "releves_incidents")
Machine = _record_model("Machine", "machine")
Maintenance = _record_model("Maintenance", "maintenance")

RECORD_MODELS: Final[tuple[type[BronzeRecord], ...]] = (
    Telemetry,
    ReleveIncident,
    Machine,
    Maintenance,
)

__all__ = [
    "BRONZE_SCHEMA",
    "RECORD_MODELS",
    "SOURCE_COLUMNS",
    "TECHNICAL_COLUMNS",
    "Base",
    "BatchStatus",
    "BronzeRecord",
    "IngestionBatch",
    "Machine",
    "Maintenance",
    "ReleveIncident",
    "Telemetry",
    "derived_column_names",
    "validate_source_columns",
]
