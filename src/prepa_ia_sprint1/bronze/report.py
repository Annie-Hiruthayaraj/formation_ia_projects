"""Rapport Markdown d'un lot Bronze : lecture du lot **réellement chargé**.

Usage ::

    python -m prepa_ia_sprint1.bronze.report                 # dernier lot
    python -m prepa_ia_sprint1.bronze.report --batch-id <id>

Écrit ``artifacts/bronze/rapport_<batch_id>.md``. Tout est lu dans PostgreSQL (tables
``bronze.*`` filtrées par ``batch_id`` et registre ``bronze.ingestion_batch``) ;
rien n'est écrit en base. Les statistiques numériques sont des **lectures** : les
valeurs TEXT sont converties à la volée dans la requête, jamais stockées.

Règles de lecture :

- ``NUMBER`` (famille ``int``/``float``) : min, max, moyenne et médiane sur les
  valeurs non vides **convertibles** ; ``n`` et le nombre de conversions impossibles
  sont affichés.
- ``DATETIME`` : bornes chronologiques (min/max) après validation du format, pas de
  moyenne.
- ``IDENTIFIER`` / ``CATEGORIAL`` / ``FREE_TEXT`` / ``UNKNOWN`` : ni moyenne ni
  médiane ; nombre de valeurs distinctes (et modalités pour ``CATEGORIAL``).
- Exemples masqués pour ``MASKED_COLUMNS`` (données personnelles ou texte libre).
"""

import argparse
import hashlib
import re
import sys
import uuid
from collections.abc import Sequence
from dataclasses import dataclass, field
from datetime import date, datetime, time
from pathlib import Path
from typing import Any, Final

from sqlalchemy import Column, Engine, Numeric, Table, case, cast, func, select, text
from sqlalchemy.engine import Connection

from prepa_ia_sprint1.bronze.infer import is_datetime
from prepa_ia_sprint1.bronze.models import (
    BRONZE_SCHEMA,
    ORTHOGONAL_SUFFIX,
    SEMANTIC_SUFFIX,
    SOURCE_COLUMNS,
    Base,
    IngestionBatch,
)
from prepa_ia_sprint1.bronze.row_metrics import CHECKSUM_DESCRIPTION, CHECKSUM_VERSION

PROJECT_ROOT: Final = Path(__file__).resolve().parents[3]
DEFAULT_ARTIFACTS_DIR: Final = PROJECT_ROOT / "artifacts" / "bronze"
DEFAULT_DATAS_DIR: Final = PROJECT_ROOT / "datas"

MASKED_COLUMNS: Final = frozenset({"operator_name", "operator_badge", "comment"})
MASK: Final = "***"
MAX_CATEGORIES_SHOWN: Final = 10
SATURATION_MIN_COUNT: Final = 5  # valeurs décimales identiques à une borne → signalé
# Même définition que infer.is_float, en expression régulière PostgreSQL.
PG_NUMERIC_RE: Final = r"^[+-]?([0-9]+\.[0-9]*|\.[0-9]+|[0-9]+)([eE][+-]?[0-9]+)?$"


# --- Lectures -------------------------------------------------------------------


@dataclass(slots=True)
class FieldReading:
    name: str
    pg_type: str
    type_pairs: list[tuple[str, str, int]]  # (orthogonal, sémantique, lignes)
    non_empty: int
    null: int
    empty_string: int
    distinct: int
    examples: list[str]
    numeric: dict[str, Any] | None = None
    temporal: dict[str, Any] | None = None
    categories: list[tuple[str, int]] = field(default_factory=list)

    @property
    def orthogonal(self) -> str:
        return self.type_pairs[0][0] if len(self.type_pairs) == 1 else "AMBIGU"

    @property
    def semantic(self) -> str:
        return self.type_pairs[0][1] if len(self.type_pairs) == 1 else "AMBIGU"

    @property
    def empty(self) -> int:
        return self.null + self.empty_string


def _table(name: str) -> Table:
    return Base.metadata.tables[f"{BRONZE_SCHEMA}.{name}"]


def _pg_types(conn: Connection, table: str) -> dict[str, str]:
    rows = conn.execute(
        text(
            "SELECT column_name, upper(data_type) FROM information_schema.columns "
            "WHERE table_schema = :schema AND table_name = :table"
        ),
        {"schema": BRONZE_SCHEMA, "table": table},
    )
    return {name: data_type for name, data_type in rows}


def _is_empty(col: Column[Any]) -> Any:
    return (col.is_(None)) | (col == "")


def read_numeric(conn: Connection, t: Table, col: Column[Any], batch_id: uuid.UUID) -> dict[str, Any]:
    """Lecture à la volée : CASE garantit qu'aucune valeur non convertible n'est castée."""
    ok = col.regexp_match(PG_NUMERIC_RE)
    as_num = case((ok, cast(col, Numeric)), else_=None)
    row = conn.execute(
        select(
            func.count().filter(ok).label("n"),
            func.count().filter(~_is_empty(col) & ~ok).label("impossible"),
            func.min(as_num).label("min"),
            func.max(as_num).label("max"),
            func.avg(as_num).label("mean"),
            func.percentile_cont(0.5).within_group(as_num).label("median"),
        ).where(t.c.batch_id == batch_id)
    ).one()
    reading = row._asdict()
    # Effectif aux bornes : beaucoup de valeurs identiques au min/max évoque un écrêtage.
    reading["at_min"] = reading["at_max"] = 0
    if reading["n"]:
        bounds = conn.execute(
            select(
                func.count().filter(as_num == reading["min"]),
                func.count().filter(as_num == reading["max"]),
            ).where(t.c.batch_id == batch_id)
        ).one()
        reading["at_min"], reading["at_max"] = bounds
    return reading


def _parse_temporal(value: str) -> tuple[str, date | datetime | time]:
    if re.fullmatch(r"\d{2}:\d{2}(:\d{2}(\.\d+)?)?", value):
        return "time", time.fromisoformat(value)
    if re.fullmatch(r"\d{4}-\d{2}-\d{2}", value):
        return "date", date.fromisoformat(value)
    parsed = datetime.fromisoformat(value)
    return ("datetime_tz" if parsed.tzinfo else "datetime"), parsed


def read_temporal(conn: Connection, t: Table, col: Column[Any], batch_id: uuid.UUID) -> dict[str, Any]:
    """Bornes chronologiques des valeurs au format validé (par valeur distincte)."""
    rows = conn.execute(
        select(col, func.count())
        .where(t.c.batch_id == batch_id, ~_is_empty(col))
        .group_by(col)
    ).all()
    valid: list[tuple[str, date | datetime | time, int]] = []
    invalid = 0
    kinds: set[str] = set()
    for value, n in rows:
        if is_datetime(value):
            kind, parsed = _parse_temporal(value)
            kinds.add(kind)
            valid.append((value, parsed, n))
        else:
            invalid += n
    reading: dict[str, Any] = {
        "n": sum(n for *_, n in valid),
        "invalid": invalid,
        "kinds": sorted(kinds),
        "min": None,
        "max": None,
    }
    if valid and len(kinds) == 1:  # comparer seulement des valeurs de même nature
        ordered = sorted(valid, key=lambda item: item[1])  # type: ignore[arg-type, return-value]
        reading["min"], reading["max"] = ordered[0][0], ordered[-1][0]
    return reading


def read_field(
    conn: Connection, table: str, name: str, batch_id: uuid.UUID, pg_types: dict[str, str]
) -> FieldReading:
    t = _table(table)
    col = t.c[name]
    in_batch = t.c.batch_id == batch_id
    counts = conn.execute(
        select(
            func.count().filter(col.is_(None)).label("null"),
            func.count().filter(col == "").label("empty_string"),
            func.count().filter(~_is_empty(col)).label("non_empty"),
            func.count(func.distinct(case((~_is_empty(col), col)))).label("distinct"),
        ).where(in_batch)
    ).one()
    pairs = conn.execute(
        select(t.c[name + ORTHOGONAL_SUFFIX], t.c[name + SEMANTIC_SUFFIX], func.count())
        .where(in_batch)
        .group_by(t.c[name + ORTHOGONAL_SUFFIX], t.c[name + SEMANTIC_SUFFIX])
        .order_by(func.count().desc())
    ).all()
    examples = [
        MASK if name in MASKED_COLUMNS else v
        for v in conn.execute(
            select(col)
            .where(in_batch, ~_is_empty(col))
            .group_by(col)
            .order_by(func.min(t.c.source_record_index))
            .limit(3)
        ).scalars()
    ]
    reading = FieldReading(
        name=name,
        pg_type=pg_types[name],
        type_pairs=[(o, s, n) for o, s, n in pairs],
        non_empty=counts.non_empty,
        null=counts.null,
        empty_string=counts.empty_string,
        distinct=counts.distinct,
        examples=examples,
    )
    if reading.semantic == "NUMBER" and reading.orthogonal in {"int", "float"}:
        reading.numeric = read_numeric(conn, t, col, batch_id)
    elif reading.semantic == "DATETIME":
        reading.temporal = read_temporal(conn, t, col, batch_id)
    elif reading.semantic == "CATEGORIAL" and name not in MASKED_COLUMNS:
        reading.categories = list(
            conn.execute(
                select(col, func.count())
                .where(in_batch, ~_is_empty(col))
                .group_by(col)
                .order_by(func.count().desc(), col)
                .limit(MAX_CATEGORIES_SHOWN)
            ).all()
        )
    return reading


# --- Ambiguïtés connues des sources (lecture seule) -----------------------------------

KNOWN_CHECKS: Final[dict[str, list[tuple[str, str]]]] = {
    "telemetry": [
        (
            "couples (machine_id, timestamp) présents plusieurs fois (non dédoublonnés en Bronze)",
            "SELECT coalesce(sum(n - 1), 0) FROM (SELECT count(*) AS n FROM bronze.telemetry "
            "WHERE batch_id = :b GROUP BY machine_id, timestamp HAVING count(*) > 1) d",
        ),
    ],
    "maintenance": [
        (
            "lignes « SIMULATION PEDAGOGIQUE » (données simulées, à exclure ou marquer en Silver)",
            "SELECT count(*) FROM bronze.maintenance WHERE batch_id = :b "
            "AND description LIKE 'SIMULATION PEDAGOGIQUE%'",
        ),
    ],
}


# Ambiguïtés de sens connues (documentées aux étapes 1 à 4), non détectables par compte.
KNOWN_NOTES: Final[dict[str, list[str]]] = {
    "telemetry": [
        "une mesure vide (`''`) peut signifier capteur absent, panne ou non-transmission : "
        "la complétude ne dit pas laquelle",
    ],
    "releves_incidents": [
        "`date` et `time` sont séparés et sans fuseau : l'horodatage complet est à reconstruire en Silver",
        "`operator_name` est classé `FREE_TEXT` par la règle R7, mais c'est une donnée personnelle",
        "`severity` est `int / CATEGORIAL` : niveau ordinal, pas une quantité",
    ],
    "maintenance": [
        "`maintenance_id` est `int / IDENTIFIER` : ne pas l'agréger",
        "`related_incident_id` NULL signifie « pas d'incident lié » (maintenance proactive), "
        "pas une valeur manquante",
    ],
}


def table_ambiguities(conn: Connection, table: str, fields: list[FieldReading], batch_id: uuid.UUID,
                      summary: dict[str, Any]) -> list[str]:
    notes: list[str] = []
    for f in fields:
        if len(f.type_pairs) > 1:
            notes.append(f"`{f.name}` : plusieurs paires de types dans le lot {f.type_pairs}")
        if f.semantic == "UNKNOWN":
            notes.append(f"`{f.name}` : type `text / UNKNOWN`, validation humaine requise")
        if f.numeric and f.numeric["impossible"]:
            notes.append(f"`{f.name}` : {f.numeric['impossible']} valeur(s) non convertible(s) en nombre")
        if f.temporal and f.temporal["invalid"]:
            notes.append(f"`{f.name}` : {f.temporal['invalid']} valeur(s) au format date/heure invalide")
        if f.temporal and len(f.temporal["kinds"]) > 1:
            notes.append(f"`{f.name}` : natures temporelles mélangées {f.temporal['kinds']}, pas de bornes")
        if f.numeric and f.orthogonal == "float":
            for side in ("min", "max"):
                if f.numeric[f"at_{side}"] >= SATURATION_MIN_COUNT:
                    notes.append(
                        f"`{f.name}` : {f.numeric[f'at_{side}']} valeurs exactement au {side} "
                        f"({f.numeric[side]}) — possible écrêtage capteur, à confirmer"
                    )
        if f.temporal and f.temporal["kinds"] == ["datetime"]:
            notes.append(f"`{f.name}` : date-heure sans fuseau horaire (local ou UTC non précisé)")
        if f.null and f.empty_string:
            notes.append(f"`{f.name}` : vides sous deux formes (NULL={f.null}, ''={f.empty_string})")
    for column in summary.get("columns_needing_review", []):
        notes.append(f"`{column}` : signalée à l'inférence comme à valider")
    notes += KNOWN_NOTES.get(table, [])
    for label, sql in KNOWN_CHECKS.get(table, []):
        n = conn.execute(text(sql), {"b": batch_id}).scalar_one()
        if n:
            notes.append(f"{n} {label}")
    return notes


# --- Rendu Markdown ---------------------------------------------------------------------


def _fmt(value: Any) -> str:
    """Moyenne / médiane : valeur calculée, arrondie à 4 décimales."""
    if value is None:
        return "–"
    return f"{float(value):.4f}".rstrip("0").rstrip(".")


def _raw(value: Any) -> str:
    """Min / max : valeur lue telle quelle (NUMERIC PostgreSQL garde l'écriture source)."""
    return "–" if value is None else str(value)


def _encoding(table: str, summary: dict[str, Any], datas_dir: Path) -> str:
    if summary.get("source_encoding"):
        return summary["source_encoding"]
    path = datas_dir / summary.get("source", "")
    if path.is_file():
        data = path.read_bytes()
        if hashlib.sha256(data).hexdigest() == summary.get("source_sha256"):
            detected = "ascii" if data.isascii() else "utf-8"
            return f"{detected} (non enregistré dans le lot ; déduit du fichier actuel, SHA-256 identique)"
    return "non enregistré dans le lot (lu en UTF-8 strict)"


def render_report(engine: Engine, batch_id: uuid.UUID, datas_dir: Path = DEFAULT_DATAS_DIR) -> str:
    with engine.connect() as conn:
        batch = conn.execute(select(IngestionBatch.__table__).where(IngestionBatch.batch_id == batch_id)).one_or_none()
        if batch is None:
            raise LookupError(f"lot {batch_id} introuvable dans bronze.ingestion_batch")
        summaries: dict[str, dict[str, Any]] = batch.sources_summary or {}
        out: list[str] = [
            f"# Rapport Bronze — lot `{batch_id}`",
            "",
            f"- Statut : **{batch.status}**"
            + ("" if batch.status == "SUCCEEDED" else " — ne pas passer à Silver sans revue"),
            f"- Début : {batch.started_at.isoformat()} · Fin : "
            f"{batch.ended_at.isoformat() if batch.ended_at else '–'} · Durée totale : "
            f"{batch.total_duration if batch.total_duration is not None else '–'} s",
            f"- Généré le : {datetime.now().astimezone().isoformat(timespec='seconds')} "
            "(lecture PostgreSQL, filtre `batch_id`, aucune écriture)",
            "",
            "## Règles de lecture",
            "",
            "- CSV : `csv.DictReader`, `newline=\"\"`, UTF-8 strict ; en-têtes dupliqués ou "
            "manquants refusés ; lignes de largeur incorrecte journalisées (`ROW_WIDTH`). "
            "Un champ CSV vide est conservé tel quel (`''`).",
            "- SQL : `INSERT … VALUES` analysés par sqlglot (dialecte PostgreSQL), **jamais "
            "exécutés** ; `NULL` → NULL, littéral → son texte.",
            "- Valeurs conservées en `TEXT`, sans conversion. Les statistiques ci-dessous "
            "convertissent à la lecture uniquement.",
            f"- Checksum : `{CHECKSUM_VERSION}` — {CHECKSUM_DESCRIPTION}.",
            "- Inférence des types : version "
            + ", ".join(sorted({s.get("inference_ruleset_version", "?") for s in summaries.values()}) or ["?"])
            + " (`bronze/infer.py`).",
            "- Statistiques : `NUMBER` → min/max/moyenne/médiane sur les valeurs présentes "
            "convertibles ; `DATETIME` → bornes chronologiques ; identifiants et catégories → "
            "aucune moyenne.",
            f"- Exemples masqués : {', '.join(f'`{c}`' for c in sorted(MASKED_COLUMNS))}.",
            "",
            "## Contrôle des comptes",
            "",
            "| table | lues | insérées | erreurs | lues = insérées + erreurs | lignes PostgreSQL (batch_id) | = insérées |",
            "|---|---:|---:|---:|:-:|---:|:-:|",
        ]
        all_ok = True
        pg_counts: dict[str, int] = {}
        for table in SOURCE_COLUMNS:
            s = summaries.get(table, {})
            pg_counts[table] = conn.execute(
                select(func.count()).select_from(_table(table)).where(_table(table).c.batch_id == batch_id)
            ).scalar_one()
            read, ins, err = s.get("read", 0), s.get("inserted", 0), s.get("errors", 0)
            balanced, matches = read == ins + err, pg_counts[table] == ins
            all_ok &= balanced and matches and bool(s)
            out.append(
                f"| `bronze.{table}` | {read} | {ins} | {err} | {'✅' if balanced else '❌'} | "
                f"{pg_counts[table]} | {'✅' if matches else '❌'} |"
            )
        out += ["", "Comptes cohérents : " + ("**oui**" if all_ok else "**non — voir ci-dessus**"), ""]

        for table, columns in SOURCE_COLUMNS.items():
            s = summaries.get(table)
            out += [f"## `bronze.{table}`", ""]
            if not s:
                out += ["Structure absente du registre de ce lot.", ""]
                continue
            pg_types = _pg_types(conn, table)
            fields = [read_field(conn, table, c, batch_id, pg_types) for c in columns]
            out += [
                f"- Fichier d'origine : `{s.get('source')}` · {s.get('source_size_bytes', '?')} octets · "
                f"encodage : {_encoding(table, s, datas_dir)}",
                f"- SHA-256 du fichier : `{s.get('source_sha256', '?')}`",
                f"- Début : {s.get('started_at')} · Fin : {s.get('ended_at')} · Durée : "
                f"{s.get('duration_seconds')} s",
                f"- Lignes lues : {s.get('read')} · insérées : {s.get('inserted')} · en erreur : "
                f"{s.get('errors')}"
                + (f" {s['errors_by_category']}" if s.get("errors_by_category") else "")
                + f" · statut : {s.get('status')}",
                f"- Champs source : {len(columns)} (× 3 colonnes Bronze + 4 techniques)",
            ]
            if s.get("refusal"):
                out.append(f"- **Structure refusée** : {s['refusal']}")
            out += [
                "",
                "### Dictionnaire",
                "",
                "| champ | type PostgreSQL | orthogonal | sémantique | non vides | vides (NULL / '') | distincts | exemples |",
                "|---|---|---|---|---:|---:|---:|---|",
            ]
            for f in fields:
                out.append(
                    f"| `{f.name}` | {f.pg_type} | {f.orthogonal} | {f.semantic} | {f.non_empty} | "
                    f"{f.empty} ({f.null} / {f.empty_string}) | {f.distinct} | "
                    + ", ".join(f"`{e}`" for e in f.examples).replace("|", "\\|")
                    + " |"
                )
            numeric = [f for f in fields if f.numeric]
            if numeric:
                out += [
                    "",
                    "### Lecture numérique (conversion à la lecture, non stockée)",
                    "",
                    "| champ | n convertibles | conversions impossibles | vides exclus | min (effectif) | max (effectif) | moyenne | médiane |",
                    "|---|---:|---:|---:|---:|---:|---:|---:|",
                ]
                for f in numeric:
                    r = f.numeric or {}
                    out.append(
                        f"| `{f.name}` | {r['n']} | {r['impossible']} | {f.empty} | "
                        f"{_raw(r['min'])} ({r['at_min']}) | {_raw(r['max'])} ({r['at_max']}) | "
                        f"{_fmt(r['mean'])} | {_fmt(r['median'])} |"
                    )
            temporal = [f for f in fields if f.temporal]
            if temporal:
                out += [
                    "",
                    "### Bornes chronologiques (format validé, pas de moyenne)",
                    "",
                    "| champ | nature | n valides | invalides | min | max |",
                    "|---|---|---:|---:|---|---|",
                ]
                for f in temporal:
                    r = f.temporal or {}
                    out.append(
                        f"| `{f.name}` | {', '.join(r['kinds']) or '–'} | {r['n']} | {r['invalid']} | "
                        f"{r['min'] or '–'} | {r['max'] or '–'} |"
                    )
            others = [f for f in fields if not f.numeric and not f.temporal]
            if others:
                out += [
                    "",
                    "### Identifiants, catégories et textes (pas de moyenne)",
                    "",
                    "| champ | sémantique | distincts | modalités (effectif) |",
                    "|---|---|---:|---|",
                ]
                for f in others:
                    if f.name in MASKED_COLUMNS and f.semantic == "CATEGORIAL":
                        shown = MASK
                    else:
                        shown = ", ".join(f"`{v}` ({n})" for v, n in f.categories) or "–"
                    out.append(f"| `{f.name}` | {f.semantic} | {f.distinct} | {shown} |")
            notes = table_ambiguities(conn, table, fields, batch_id, s)
            out += ["", "### Ambiguïtés", ""] + ([f"- {n}" for n in notes] or ["- aucune détectée"])
            out.append("")
    return "\n".join(out)


def latest_batch_id(engine: Engine) -> uuid.UUID:
    with engine.connect() as conn:
        batch_id = conn.execute(
            select(IngestionBatch.batch_id).order_by(IngestionBatch.started_at.desc()).limit(1)
        ).scalar_one_or_none()
    if batch_id is None:
        raise LookupError("aucun lot dans bronze.ingestion_batch")
    return batch_id


def write_report(
    batch_id: uuid.UUID | None = None,
    *,
    engine: Engine | None = None,
    artifacts_dir: Path = DEFAULT_ARTIFACTS_DIR,
    datas_dir: Path = DEFAULT_DATAS_DIR,
) -> Path:
    if engine is None:
        from prepa_ia_sprint1.db import make_engine

        engine = make_engine()
    batch_id = batch_id or latest_batch_id(engine)
    content = render_report(engine, batch_id, datas_dir)
    artifacts_dir.mkdir(parents=True, exist_ok=True)
    path = artifacts_dir / f"rapport_{batch_id}.md"
    path.write_text(content, encoding="utf-8")
    return path


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Rapport Markdown d'un lot Bronze")
    parser.add_argument("--batch-id", type=uuid.UUID, default=None, help="défaut : dernier lot")
    parser.add_argument("--artifacts", type=Path, default=DEFAULT_ARTIFACTS_DIR)
    args = parser.parse_args(argv)
    print(write_report(args.batch_id, artifacts_dir=args.artifacts))
    return 0


if __name__ == "__main__":
    sys.exit(main())
