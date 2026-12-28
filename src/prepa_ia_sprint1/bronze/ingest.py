"""Ingestion Bronze : sources brutes → tables ``bronze.*``.

Usage ::

    python -m prepa_ia_sprint1.bronze.ingest            # ingère (nouveau batch_id)
    python -m prepa_ia_sprint1.bronze.ingest --check    # contrôle, aucune écriture

Le SQL source n'est jamais exécuté : ``machine.sql`` est seulement analysé par
sqlglot (``infer.read_sql_insert_statements``). Aucune ligne n'est supprimée,
corrigée ni dédoublonnée.

Frontières de transaction
=========================

T0  Registre ``RUNNING`` : ``IngestionBatch`` est inséré puis **validé seul**, dans
    sa propre session, avant toute donnée. Un arrêt brutal laisse donc une trace
    ``RUNNING`` visible, jamais un lot orphelin.

T1…Tn  Un paquet = une transaction. Au plus ``CHUNK_SIZE`` (1 000) objets ORM :
    ``add_all()`` → ``flush()`` → ``commit()``, puis ``expunge_all()`` libère le paquet.
    Les paquets déjà validés restent acquis quoi qu'il arrive ensuite.

Ti′ Reprise d'un paquet en échec. Sur PostgreSQL, après une erreur SQL, la
    transaction est inutilisable (``InFailedSqlTransaction``) : un ``except`` ne suffit
    pas. On fait donc ``rollback()`` **du seul paquet**, puis on rejoue ses lignes dans
    une nouvelle transaction, chacune dans un savepoint (``begin_nested()``) : une
    ligne fautive n'annule que son savepoint, elle est journalisée, les autres sont
    validées par un ``commit()`` final. Les savepoints n'existent que pour les paquets
    en échec : en fonctionnement normal, 135 626 lignes = 136 transactions, aucun
    savepoint.

Tf  Clôture : statut, ``ended_at``, ``total_duration`` et ``sources_summary`` sont
    écrits dans une dernière transaction séparée, y compris après une exception
    (statut ``FAILED``).

Statut final
============

- ``SUCCEEDED`` : toutes les structures lues, toute ligne lue insérée, aucune erreur.
- ``PARTIAL``   : toutes les structures lues, mais au moins une ligne en erreur
  (journalisée). Un lot ``PARTIAL`` ne doit pas passer à Silver sans revue.
- ``FAILED``    : une structure refusée (en-tête, encodage, format), une exception,
  ou une ligne lue qui n'est ni insérée ni journalisée (invariant
  ``lues = insérées + erreurs`` rompu).

Chaque exécution reçoit un **nouveau** ``batch_id`` (``uuid4()`` une seule fois) :
rejouer n'écrase pas un lot précédent. Les lots antérieurs ayant ingéré un fichier de
même SHA-256 sont signalés dans ``sources_summary`` (``previous_batches_same_file``).

Journal d'erreurs : ``artifacts/bronze/errors_<batch_id>.jsonl``. Il contient
source, table, rang, ligne physique, catégorie et ``batch_id``, plus un détail
technique (classe d'erreur, SQLSTATE, contrainte). Jamais de valeur de ligne, de
texte libre, de message SQL brut (qui peut citer des valeurs) ni d'URL de connexion.
"""

import argparse
import csv
import hashlib
import json
import logging
import sys
import uuid
from collections import Counter
from collections.abc import Callable, Iterator, Sequence
from dataclasses import dataclass, field
from datetime import UTC, datetime
from decimal import Decimal
from enum import StrEnum
from pathlib import Path
from typing import IO, Any, Final

from sqlalchemy import Engine, select
from sqlalchemy.exc import DataError, DBAPIError, IntegrityError
from sqlalchemy.orm import Session
from sqlglot.errors import SqlglotError

from prepa_ia_sprint1.bronze.infer import (
    CSV_SOURCES,
    RULESET_VERSION,
    SQL_SOURCE,
    SqlInsert,
    infer_table,
    read_csv_columns,
    read_sql_insert_statements,
    row_type_columns,
)
from prepa_ia_sprint1.bronze.models import (
    SOURCE_COLUMNS,
    BatchStatus,
    BronzeRecord,
    IngestionBatch,
    Machine,
    Maintenance,
    ReleveIncident,
    Telemetry,
)
from prepa_ia_sprint1.bronze.row_metrics import CHECKSUM_VERSION, checksum_row, completeness

log = logging.getLogger(__name__)

PROJECT_ROOT: Final = Path(__file__).resolve().parents[3]
DEFAULT_DATAS_DIR: Final = PROJECT_ROOT / "datas"
DEFAULT_ARTIFACTS_DIR: Final = PROJECT_ROOT / "artifacts" / "bronze"
CHUNK_SIZE: Final = 1000

MODELS: Final[dict[str, type[BronzeRecord]]] = {
    "telemetry": Telemetry,
    "releves_incidents": ReleveIncident,
    "machine": Machine,
    "maintenance": Maintenance,
}

_EXTRA: Final = "\x00__extra__"  # restkey : champs en trop
_MISSING: Final = object()  # restval : champs manquants


class ErrorCategory(StrEnum):
    # Refus d'une structure entière
    HEADER_DUPLICATE = "HEADER_DUPLICATE"
    HEADER_MISMATCH = "HEADER_MISMATCH"
    DECODE = "DECODE"
    CSV_FORMAT = "CSV_FORMAT"
    SQL_PARSE = "SQL_PARSE"
    SOURCE_MISSING = "SOURCE_MISSING"
    # Erreur d'une ligne
    ROW_WIDTH = "ROW_WIDTH"
    ROW_BUILD = "ROW_BUILD"
    DB_INTEGRITY = "DB_INTEGRITY"
    DB_DATA = "DB_DATA"
    DB_ERROR = "DB_ERROR"


class StructureRefused(Exception):
    def __init__(self, category: ErrorCategory, detail: str) -> None:
        super().__init__(f"{category}: {detail}")
        self.category = category
        self.detail = detail


@dataclass(slots=True)
class SourceRecord:
    index: int  # rang 1-based dans la structure → source_record_index
    line: int | None  # ligne physique de fin d'enregistrement (CSV), None pour SQL
    values: list[str | None] | None  # dans l'ordre de SOURCE_COLUMNS ; None si refusée
    error: ErrorCategory | None = None
    detail: str = ""


@dataclass(slots=True)
class StructureSummary:
    table: str
    source: str
    started_at: datetime
    source_size_bytes: int = 0
    source_sha256: str = ""
    source_encoding: str = ""
    ended_at: datetime | None = None
    read: int = 0
    inserted: int = 0  # en --check : lignes qui seraient insérées
    errors: int = 0
    failed_chunks: int = 0
    errors_by_category: Counter[str] = field(default_factory=Counter)
    refusal: dict[str, str] | None = None
    columns_needing_review: list[str] = field(default_factory=list)
    previous_batches_same_file: list[str] = field(default_factory=list)

    @property
    def balanced(self) -> bool:
        return self.read == self.inserted + self.errors

    @property
    def status(self) -> str:
        if self.refusal is not None:
            return "REFUSED"
        if not self.balanced:
            return "UNBALANCED"
        return "ROW_ERRORS" if self.errors else "OK"

    def as_json(self) -> dict[str, Any]:
        ended = self.ended_at or self.started_at
        return {
            "source": self.source,
            "source_size_bytes": self.source_size_bytes,
            "source_sha256": self.source_sha256,
            "source_encoding": self.source_encoding,
            "checksum_version": CHECKSUM_VERSION,
            "started_at": self.started_at.isoformat(),
            "ended_at": ended.isoformat(),
            "duration_seconds": round((ended - self.started_at).total_seconds(), 3),
            "read": self.read,
            "inserted": self.inserted,
            "errors": self.errors,
            "errors_by_category": dict(self.errors_by_category),
            "failed_chunks": self.failed_chunks,
            "status": self.status,
            "refusal": self.refusal,
            "inference_ruleset_version": RULESET_VERSION,
            "columns_needing_review": self.columns_needing_review,
            "previous_batches_same_file": self.previous_batches_same_file,
        }


@dataclass(slots=True)
class IngestionReport:
    batch_id: uuid.UUID
    check: bool
    status: BatchStatus
    started_at: datetime
    ended_at: datetime
    total_duration: Decimal
    sources_summary: dict[str, dict[str, Any]]
    errors_path: Path | None
    error_samples: list[dict[str, Any]]


# --- Journal d'erreurs ----------------------------------------------------------


class ErrorLog:
    """Écrit le JSONL (hors --check) et garde un échantillon en mémoire."""

    def __init__(self, batch_id: uuid.UUID, path: Path | None, sample_size: int = 20) -> None:
        self.batch_id = batch_id
        self.path = path
        self.samples: list[dict[str, Any]] = []
        self._sample_size = sample_size
        self._file: IO[str] | None = None
        if path is not None:
            path.parent.mkdir(parents=True, exist_ok=True)
            self._file = path.open("w", encoding="utf-8")

    def write(
        self,
        summary: StructureSummary,
        category: ErrorCategory,
        *,
        record_index: int | None = None,
        line: int | None = None,
        detail: str = "",
    ) -> None:
        entry = {
            "batch_id": str(self.batch_id),
            "source": summary.source,
            "table": f"bronze.{summary.table}",
            "record_index": record_index,
            "line": line,
            "category": category.value,
            "detail": detail,
            "logged_at": datetime.now(UTC).isoformat(),
        }
        if self._file is not None:
            self._file.write(json.dumps(entry, ensure_ascii=False) + "\n")
        if len(self.samples) < self._sample_size:
            self.samples.append(entry)

    def close(self) -> None:
        if self._file is not None:
            self._file.close()


def db_error_detail(error: DBAPIError) -> tuple[ErrorCategory, str]:
    """Catégorie et détail sans valeurs : classe, SQLSTATE, nom de contrainte."""
    category = (
        ErrorCategory.DB_INTEGRITY
        if isinstance(error, IntegrityError)
        else ErrorCategory.DB_DATA
        if isinstance(error, DataError)
        else ErrorCategory.DB_ERROR
    )
    orig = error.orig
    sqlstate = getattr(orig, "sqlstate", None)
    diag = getattr(orig, "diag", None)
    constraint = getattr(diag, "constraint_name", None) if diag is not None else None
    parts = [type(orig).__name__ if orig is not None else type(error).__name__]
    if sqlstate:
        parts.append(f"sqlstate={sqlstate}")
    if constraint:
        parts.append(f"constraint={constraint}")
    return category, " ".join(parts)


# --- Lecture des sources ----------------------------------------------------------


def file_fingerprint(path: Path) -> tuple[int, str, str]:
    """Taille, SHA-256 et encodage effectif (ascii si aucun octet ≥ 0x80, sinon utf-8)."""
    digest = hashlib.sha256()
    ascii_only = True
    with path.open("rb") as f:
        for block in iter(lambda: f.read(1 << 20), b""):
            digest.update(block)
            ascii_only = ascii_only and block.isascii()
    return path.stat().st_size, digest.hexdigest(), "ascii" if ascii_only else "utf-8"


def validate_header(header: Sequence[str] | None, expected: tuple[str, ...], where: str) -> None:
    if not header:
        raise StructureRefused(ErrorCategory.HEADER_MISMATCH, f"{where} : en-tête absent")
    duplicates = sorted(name for name, n in Counter(header).items() if n > 1)
    if duplicates:
        raise StructureRefused(ErrorCategory.HEADER_DUPLICATE, f"{where} : {duplicates}")
    missing = [c for c in expected if c not in header]
    unexpected = [c for c in header if c not in expected]
    if missing or unexpected:
        raise StructureRefused(
            ErrorCategory.HEADER_MISMATCH,
            f"{where} : manquantes={missing} inattendues={unexpected}",
        )


def iter_csv_records(path: Path, expected: tuple[str, ...]) -> Iterator[SourceRecord]:
    """Lecture en flux ; refuse en-têtes dupliqués/manquants, signale les largeurs fausses."""
    try:
        with path.open(encoding="utf-8", newline="") as f:
            reader = csv.DictReader(f, restkey=_EXTRA, restval=_MISSING)  # type: ignore[arg-type]
            validate_header(reader.fieldnames, expected, path.name)
            width = len(expected)
            for index, row in enumerate(reader, start=1):
                extra = row.get(_EXTRA)
                missing = sum(v is _MISSING for v in row.values())
                if extra or missing:
                    found = width + len(extra or ()) - missing
                    yield SourceRecord(
                        index,
                        reader.line_num,
                        None,
                        ErrorCategory.ROW_WIDTH,
                        f"{found} champs au lieu de {width}",
                    )
                else:
                    yield SourceRecord(index, reader.line_num, [row[c] for c in expected])
    except UnicodeDecodeError as error:
        raise StructureRefused(
            ErrorCategory.DECODE, f"{path.name} : UTF-8 invalide à l'octet {error.start}"
        ) from None
    except csv.Error as error:
        raise StructureRefused(ErrorCategory.CSV_FORMAT, f"{path.name} : {error}") from None


def sql_statements_for(
    inserts: Sequence[SqlInsert], table: str, expected: tuple[str, ...], source: str
) -> list[SqlInsert]:
    """INSERT de la table, liste de colonnes validée (refus immédiat sinon)."""
    statements = [insert for insert in inserts if insert.table == table]
    if not statements:
        raise StructureRefused(ErrorCategory.HEADER_MISMATCH, f"{source} : aucun INSERT {table}")
    for insert in statements:
        validate_header(insert.columns, expected, f"{source} INSERT {table}")
    return statements


def sql_columns(statements: Sequence[SqlInsert], expected: tuple[str, ...]) -> dict[str, list[str | None]]:
    """Valeurs par colonne pour l'inférence (lignes de largeur correcte seulement)."""
    columns: dict[str, list[str | None]] = {c: [] for c in expected}
    for insert in statements:
        positions = [insert.columns.index(c) for c in expected]
        for row in insert.rows:
            if len(row) == len(insert.columns):
                for c, p in zip(expected, positions):
                    columns[c].append(row[p])
    return columns


def iter_sql_records(statements: Sequence[SqlInsert], expected: tuple[str, ...]) -> Iterator[SourceRecord]:
    index = 0
    for insert in statements:
        positions = [insert.columns.index(c) for c in expected]
        for row in insert.rows:
            index += 1
            if len(row) != len(insert.columns):
                yield SourceRecord(
                    index,
                    None,
                    None,
                    ErrorCategory.ROW_WIDTH,
                    f"{len(row)} valeurs au lieu de {len(insert.columns)}",
                )
            else:
                yield SourceRecord(index, None, [row[p] for p in positions])


# --- Construction des objets ORM ----------------------------------------------------


def build_record(
    model: type[BronzeRecord],
    batch_id: uuid.UUID,
    record: SourceRecord,
    columns: tuple[str, ...],
    type_columns: dict[str, str],
) -> BronzeRecord:
    """Valeurs d'origine en TEXT, 2 types par champ, rang, empreinte, complétude."""
    assert record.values is not None
    values = record.values
    return model(
        batch_id=batch_id,
        source_record_index=record.index,
        row_checksum=checksum_row(values),
        completeness_ratio=completeness(values),
        **dict(zip(columns, values, strict=True)),
        **type_columns,
    )


# --- Chargement d'une structure -------------------------------------------------------


class StructureLoader:
    def __init__(
        self,
        *,
        batch_id: uuid.UUID,
        summary: StructureSummary,
        errors: ErrorLog,
        session: Session | None,
        chunk_size: int,
        model: type[BronzeRecord],
        columns: tuple[str, ...],
        type_columns: dict[str, str],
    ) -> None:
        self.batch_id = batch_id
        self.summary = summary
        self.errors = errors
        self.session = session  # None en --check
        self.chunk_size = chunk_size
        self.model = model
        self.columns = columns
        self.type_columns = type_columns

    def _error(self, record: SourceRecord, category: ErrorCategory, detail: str) -> None:
        self.summary.errors += 1
        self.summary.errors_by_category[category.value] += 1
        self.errors.write(
            self.summary, category, record_index=record.index, line=record.line, detail=detail
        )

    def _build(self, record: SourceRecord) -> BronzeRecord | None:
        try:
            return build_record(self.model, self.batch_id, record, self.columns, self.type_columns)
        except (TypeError, ValueError) as error:
            self._error(record, ErrorCategory.ROW_BUILD, type(error).__name__)
            return None

    def load(self, records: Iterator[SourceRecord]) -> None:
        chunk: list[SourceRecord] = []
        for record in records:
            self.summary.read += 1
            if record.error is not None:
                self._error(record, record.error, record.detail)
                continue
            chunk.append(record)
            if len(chunk) >= self.chunk_size:
                self._flush(chunk)
                chunk = []
        if chunk:
            self._flush(chunk)

    def _flush(self, chunk: list[SourceRecord]) -> None:
        built = [(r, obj) for r in chunk if (obj := self._build(r)) is not None]
        if self.session is None:  # --check : construit et valide, n'écrit rien
            self.summary.inserted += len(built)
            return
        session = self.session
        try:
            session.add_all([obj for _, obj in built])
            session.flush()
            session.commit()
            self.summary.inserted += len(built)
        except DBAPIError:
            session.rollback()  # annule ce paquet seulement ; les paquets validés restent
            self.summary.failed_chunks += 1
            log.warning(
                "bronze.%s : paquet en échec (rangs %d-%d), reprise ligne à ligne",
                self.summary.table,
                chunk[0].index,
                chunk[-1].index,
            )
            self._replay([r for r, _ in built])
        finally:
            session.expunge_all()  # libère le paquet

    def _replay(self, records: list[SourceRecord]) -> None:
        """Un savepoint par ligne, uniquement pour un paquet en échec."""
        session = self.session
        assert session is not None
        ok = 0
        for record in records:
            obj = self._build(record)
            if obj is None:
                continue
            try:
                with session.begin_nested():  # SAVEPOINT ... RELEASE / ROLLBACK TO
                    session.add(obj)
                ok += 1
            except DBAPIError as error:
                category, detail = db_error_detail(error)
                self._error(record, category, detail)
        session.commit()
        self.summary.inserted += ok


# --- Orchestration ---------------------------------------------------------------------


def _previous_batches(engine: Engine, batch_id: uuid.UUID, table: str, sha256: str) -> list[str]:
    with Session(engine) as session:
        rows = session.scalars(
            select(IngestionBatch.batch_id)
            .where(IngestionBatch.batch_id != batch_id)
            .where(IngestionBatch.sources_summary[table]["source_sha256"].astext == sha256)
            .order_by(IngestionBatch.started_at)
        )
        return [str(b) for b in rows]


def _structures(datas_dir: Path) -> list[tuple[str, Path]]:
    return [
        (table, datas_dir / (CSV_SOURCES.get(table) or SQL_SOURCE)) for table in SOURCE_COLUMNS
    ]


def run_ingestion(
    *,
    check: bool = False,
    datas_dir: Path = DEFAULT_DATAS_DIR,
    artifacts_dir: Path = DEFAULT_ARTIFACTS_DIR,
    engine: Engine | None = None,
    chunk_size: int = CHUNK_SIZE,
    now: Callable[[], datetime] = lambda: datetime.now(UTC),
) -> IngestionReport:
    if not 1 <= chunk_size <= CHUNK_SIZE:
        raise ValueError(f"chunk_size doit être entre 1 et {CHUNK_SIZE}")
    batch_id = uuid.uuid4()  # une seule fois par exécution
    started_at = now()
    if not check and engine is None:
        from prepa_ia_sprint1.db import make_engine

        engine = make_engine()

    # T0 : registre RUNNING validé avant toute donnée
    if not check:
        assert engine is not None
        with Session(engine) as session:
            session.add(
                IngestionBatch(
                    batch_id=batch_id,
                    status=BatchStatus.RUNNING.value,
                    started_at=started_at,
                    sources_summary={},
                )
            )
            session.commit()
    errors_path = None if check else artifacts_dir / f"errors_{batch_id}.jsonl"
    errors = ErrorLog(batch_id, errors_path)
    summaries: dict[str, StructureSummary] = {}
    status = BatchStatus.FAILED
    sql_inserts: list[SqlInsert] | None = None
    sql_refusal: StructureRefused | None = None

    try:
        data_session = None if check else Session(engine)
        try:
            for table, path in _structures(datas_dir):
                summary = StructureSummary(table=table, source=path.name, started_at=now())
                summaries[table] = summary
                expected = SOURCE_COLUMNS[table]
                log.info("bronze.%s ← %s", table, path.name)
                try:
                    (
                        summary.source_size_bytes,
                        summary.source_sha256,
                        summary.source_encoding,
                    ) = file_fingerprint(path)
                    if not check:
                        assert engine is not None
                        summary.previous_batches_same_file = _previous_batches(
                            engine, batch_id, table, summary.source_sha256
                        )
                    if path.name == SQL_SOURCE:
                        if sql_inserts is None and sql_refusal is None:
                            try:
                                sql_inserts = read_sql_insert_statements(path)
                            except (ValueError, SqlglotError) as error:
                                sql_refusal = StructureRefused(
                                    ErrorCategory.SQL_PARSE, f"{path.name} : {type(error).__name__}"
                                )
                        if sql_refusal is not None:
                            raise sql_refusal
                        assert sql_inserts is not None
                        statements = sql_statements_for(sql_inserts, table, expected, path.name)
                        records = iter_sql_records(statements, expected)
                        columns = sql_columns(statements, expected)
                    else:
                        with path.open(encoding="utf-8", newline="") as f:
                            validate_header(next(csv.reader(f), None), expected, path.name)
                        records = iter_csv_records(path, expected)
                        columns = read_csv_columns(path)
                    inferences = infer_table(table, {c: columns.get(c, []) for c in expected})
                    summary.columns_needing_review = [i.column for i in inferences if i.needs_review]
                    StructureLoader(
                        batch_id=batch_id,
                        summary=summary,
                        errors=errors,
                        session=data_session,
                        chunk_size=chunk_size,
                        model=MODELS[table],
                        columns=expected,
                        type_columns=row_type_columns(inferences),
                    ).load(records)
                except StructureRefused as refusal:
                    summary.refusal = {"category": refusal.category.value, "detail": refusal.detail}
                    errors.write(summary, refusal.category, detail=refusal.detail)
                    log.error("bronze.%s refusée : %s", table, refusal)
                except (FileNotFoundError, UnicodeDecodeError) as error:
                    category = (
                        ErrorCategory.DECODE
                        if isinstance(error, UnicodeDecodeError)
                        else ErrorCategory.SOURCE_MISSING
                    )
                    summary.refusal = {"category": category.value, "detail": type(error).__name__}
                    errors.write(summary, category, detail=type(error).__name__)
                finally:
                    summary.ended_at = now()
                log.info(
                    "bronze.%s : lues=%d insérées=%d erreurs=%d (%s)",
                    table, summary.read, summary.inserted, summary.errors, summary.status,
                )
        finally:
            if data_session is not None:
                data_session.close()

        if any(s.refusal is not None or not s.balanced for s in summaries.values()):
            status = BatchStatus.FAILED
        elif any(s.errors for s in summaries.values()):
            status = BatchStatus.PARTIAL
        else:
            status = BatchStatus.SUCCEEDED
    finally:
        errors.close()
        ended_at = now()
        total = Decimal(str(round((ended_at - started_at).total_seconds(), 3)))
        sources_summary = {t: s.as_json() for t, s in summaries.items()}
        # Tf : clôture du registre, même après une exception (status reste FAILED)
        if not check:
            assert engine is not None
            with Session(engine) as session:
                batch = session.get_one(IngestionBatch, batch_id)
                batch.status = status.value
                batch.ended_at = ended_at
                batch.total_duration = total
                batch.sources_summary = sources_summary
                session.commit()

    return IngestionReport(
        batch_id=batch_id,
        check=check,
        status=status,
        started_at=started_at,
        ended_at=ended_at,
        total_duration=total,
        sources_summary=sources_summary,
        errors_path=errors_path,
        error_samples=errors.samples,
    )


EXIT_CODES: Final = {BatchStatus.SUCCEEDED: 0, BatchStatus.PARTIAL: 1, BatchStatus.FAILED: 2}


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("--check", action="store_true", help="lit et valide sans aucune écriture")
    parser.add_argument("--datas", type=Path, default=DEFAULT_DATAS_DIR)
    parser.add_argument("--artifacts", type=Path, default=DEFAULT_ARTIFACTS_DIR)
    parser.add_argument("--chunk-size", type=int, default=CHUNK_SIZE)
    args = parser.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
    report = run_ingestion(
        check=args.check,
        datas_dir=args.datas,
        artifacts_dir=args.artifacts,
        chunk_size=args.chunk_size,
    )
    mode = "CHECK (aucune écriture)" if report.check else "INGESTION"
    print(f"{mode} batch_id={report.batch_id} status={report.status} "
          f"durée={report.total_duration}s")
    for table, s in report.sources_summary.items():
        print(f"  bronze.{table:<18} lues={s['read']:>7} insérées={s['inserted']:>7} "
              f"erreurs={s['errors']:>4} {s['status']}")
    if report.errors_path is not None:
        print(f"Journal : {report.errors_path}")
    return EXIT_CODES[report.status]


if __name__ == "__main__":
    sys.exit(main())
