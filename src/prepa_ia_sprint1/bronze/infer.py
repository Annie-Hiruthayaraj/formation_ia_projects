"""Inférence d'une paire ``(type_orthogonal, type_semantic)`` par colonne source.

La paire inférée pour une colonne est répétée sur toutes les lignes Bronze de cette
colonne, dans ``<nom>__orthogonal`` et ``<nom>__semantic`` (voir ``row_type_columns``).
La valeur conservée dans ``<nom>`` n'est jamais convertie : l'inférence ne fait que
lire des chaînes.

Règles — version ``RULESET_VERSION`` (à incrémenter à chaque changement de règle)
===============================================================================

Étape 1, proposition (sur un échantillon de ``SAMPLE_SIZE`` valeurs non vides) :
l'hypothèse suit le format **majoritaire** de l'échantillon (part > ``PROPOSAL_MAJORITY``),
pour que les valeurs minoritaires apparaissent ensuite comme contradictions.

R1 ``IDENTIFIER``  le nom finit par ``_id``, ``_code`` ou ``_badge``. Le nom l'emporte
                   sur les valeurs : un ``machine_id`` reste un identifiant.
                   Famille : ``int`` si toutes les valeurs sont entières, sinon ``text``.
R2 ``DATETIME``    majorité de dates, heures ou dates-heures ISO valides.
                   Famille : toujours ``text``.
R3 ``bool``        majorité de valeurs dans {0, 1, true, false} et le nom indique un indicateur
                   (``type_*``, ``is_*``, ``has_*``) → ``bool`` / ``CATEGORIAL``.
R4 ``int``         toutes les valeurs de l'échantillon sont entières → ``int`` / ``NUMBER``.
R5 ``float``       majorité de nombres décimaux (les entiers sont compatibles)
                   → ``float`` / ``NUMBER``.
R6 ``CATEGORIAL``  au plus ``MAX_CATEGORIES`` valeurs distinctes **et** le nom confirme
                   le sens (``CATEGORICAL_NAMES`` ou suffixe ``_type``). S'applique
                   aussi à une famille ``int`` (ex. ``severity``). Sans confirmation par
                   le nom, un petit nombre de valeurs ne suffit pas.
R7 ``FREE_TEXT``   texte dont au moins la moitié des valeurs contient un espace.
R8 ``UNKNOWN``     texte qu'aucune règle n'explique → validation humaine.

Étape 2, contrôle (sur **toutes** les valeurs non vides de la source) :

C1 Chaque valeur non vide est testée contre la famille et la catégorie proposées.
   Les valeurs vides (``""`` ou ``NULL``) ne sont ni compatibles ni contradictoires.
C2 Une seule valeur contradictoire suffit : la colonne mélange des formats, la paire
   devient ``text`` / ``UNKNOWN`` et ``needs_review`` passe à vrai. La majorité ne
   masque jamais une contradiction ; l'hypothèse initiale reste affichée.
C3 Une décision humaine se saisit dans ``HUMAN_OVERRIDES`` ; elle prime sur R1 à R8
   et reste soumise au contrôle C1.
"""

import csv
import random
import re
from collections.abc import Callable, Iterable, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import date, datetime, time
from enum import StrEnum
from pathlib import Path
from typing import Final

import sqlglot
from sqlglot import exp

from prepa_ia_sprint1.bronze.models import (
    ORTHOGONAL_SUFFIX,
    SEMANTIC_SUFFIX,
    SOURCE_COLUMNS,
)

RULESET_VERSION: Final = "1.0.0"


class Orthogonal(StrEnum):
    INT = "int"
    FLOAT = "float"
    BOOL = "bool"
    TEXT = "text"


class Semantic(StrEnum):
    IDENTIFIER = "IDENTIFIER"
    NUMBER = "NUMBER"
    DATETIME = "DATETIME"
    CATEGORIAL = "CATEGORIAL"
    FREE_TEXT = "FREE_TEXT"
    UNKNOWN = "UNKNOWN"


type TypePair = tuple[Orthogonal, Semantic]

SAMPLE_SIZE: Final = 500
SAMPLE_SEED: Final = 42
MAX_CATEGORIES: Final = 20
MAX_CONTRADICTION_EXAMPLES: Final = 10
FREE_TEXT_MIN_SPACE_RATIO: Final = 0.5
PROPOSAL_MAJORITY: Final = 0.5  # part strictement supérieure, sur l'échantillon

IDENTIFIER_SUFFIXES: Final = ("_id", "_code", "_badge")
FLAG_PREFIXES: Final = ("type_", "is_", "has_")
CATEGORICAL_SUFFIXES: Final = ("_type",)
CATEGORICAL_NAMES: Final = frozenset(
    {
        "severity",
        "shift",
        "criticality",
        "model",
        "production_line",
        "location",
        "component",
    }
)
BOOL_VALUES: Final = frozenset({"0", "1", "true", "false"})

# Décisions humaines validées : {(table, colonne): (famille, catégorie)}.
HUMAN_OVERRIDES: Final[Mapping[tuple[str, str], TypePair]] = {}

_INT_RE: Final = re.compile(r"[+-]?\d+")
_FLOAT_RE: Final = re.compile(r"[+-]?(\d+\.\d*|\.\d+|\d+)([eE][+-]?\d+)?")
_DATE_RE: Final = re.compile(r"\d{4}-\d{2}-\d{2}")
_TIME_RE: Final = re.compile(r"\d{2}:\d{2}(:\d{2}(\.\d+)?)?")
_DATETIME_RE: Final = re.compile(
    r"\d{4}-\d{2}-\d{2}[ T]\d{2}:\d{2}(:\d{2}(\.\d+)?)?(Z|[+-]\d{2}(:?\d{2})?)?"
)


# --- Prédicats de format : lecture seule, jamais de conversion stockée ----------


def is_int(value: str) -> bool:
    return _INT_RE.fullmatch(value) is not None


def is_float(value: str) -> bool:
    return _FLOAT_RE.fullmatch(value) is not None


def is_bool(value: str) -> bool:
    return value.lower() in BOOL_VALUES


def is_datetime(value: str) -> bool:
    """Date, heure ou date-heure ISO *valide* (``2025-02-30`` est refusé)."""
    try:
        if _DATETIME_RE.fullmatch(value):
            datetime.fromisoformat(value)
        elif _DATE_RE.fullmatch(value):
            date.fromisoformat(value)
        elif _TIME_RE.fullmatch(value):
            time.fromisoformat(value)
        else:
            return False
    except ValueError:
        return False
    return True


_FAMILY_CHECKS: Final = {
    Orthogonal.INT: is_int,
    Orthogonal.FLOAT: is_float,
    Orthogonal.BOOL: is_bool,
    Orthogonal.TEXT: lambda value: True,
}


def is_compatible(value: str, pair: TypePair, categories: frozenset[str]) -> bool:
    """La valeur respecte-t-elle la famille et la catégorie proposées ?"""
    orthogonal, semantic = pair
    if not _FAMILY_CHECKS[orthogonal](value):
        return False
    if semantic is Semantic.DATETIME:
        return is_datetime(value)
    if semantic is Semantic.CATEGORIAL and orthogonal is not Orthogonal.BOOL:
        return value in categories
    return True


# --- Résultat -----------------------------------------------------------------


@dataclass(frozen=True, slots=True)
class ColumnInference:
    table: str
    column: str
    orthogonal: Orthogonal
    semantic: Semantic
    hypothesis: TypePair
    rule: str
    examples: tuple[str, ...]
    total: int
    non_empty: int
    compatible: int
    contradiction_count: int
    contradictions: tuple[tuple[int, str], ...]
    categories: frozenset[str] = field(default_factory=frozenset)
    needs_review: bool = False
    reason: str = ""
    ruleset_version: str = RULESET_VERSION

    @property
    def pair(self) -> TypePair:
        return (self.orthogonal, self.semantic)

    @property
    def compatible_ratio(self) -> float:
        return self.compatible / self.non_empty if self.non_empty else 0.0


# --- Inférence ----------------------------------------------------------------


def _non_empty(values: Sequence[str | None]) -> list[tuple[int, str]]:
    """Couples (index source 1-based, valeur) pour les valeurs non vides."""
    return [(i, v) for i, v in enumerate(values, start=1) if v not in (None, "")]


def _name_is_categorical(column: str) -> bool:
    return column in CATEGORICAL_NAMES or column.endswith(CATEGORICAL_SUFFIXES)


def propose(column: str, sample: Sequence[str]) -> tuple[TypePair, str, frozenset[str]]:
    """Étape 1 : paire proposée, règle appliquée et catégories (si CATEGORIAL)."""
    if not sample:
        return (Orthogonal.TEXT, Semantic.UNKNOWN), "R8 aucune valeur", frozenset()
    distinct = frozenset(sample)

    def share(predicate: Callable[[str], bool]) -> float:
        return sum(map(predicate, sample)) / len(sample)

    if column.endswith(IDENTIFIER_SUFFIXES):
        family = Orthogonal.INT if share(is_int) == 1 else Orthogonal.TEXT
        return (family, Semantic.IDENTIFIER), "R1 nom identifiant", frozenset()
    if share(is_datetime) > PROPOSAL_MAJORITY:
        return (Orthogonal.TEXT, Semantic.DATETIME), "R2 date/heure ISO", frozenset()
    if column.startswith(FLAG_PREFIXES) and share(is_bool) > PROPOSAL_MAJORITY:
        return (Orthogonal.BOOL, Semantic.CATEGORIAL), "R3 indicateur 0/1", distinct

    categorical = _name_is_categorical(column) and len(distinct) <= MAX_CATEGORIES
    int_share, float_share = share(is_int), share(is_float)
    # Une colonne décimale peut contenir des valeurs rondes : int seulement si tout est entier.
    if int_share == 1 or (int_share > PROPOSAL_MAJORITY and int_share == float_share):
        if categorical:
            return (Orthogonal.INT, Semantic.CATEGORIAL), "R4+R6 codes entiers", distinct
        return (Orthogonal.INT, Semantic.NUMBER), "R4 entier", frozenset()
    if float_share > PROPOSAL_MAJORITY:
        return (Orthogonal.FLOAT, Semantic.NUMBER), "R5 décimal", frozenset()
    if categorical:
        return (Orthogonal.TEXT, Semantic.CATEGORIAL), "R6 codes limités", distinct
    spaced = sum(" " in v for v in sample) / len(sample)
    if spaced >= FREE_TEXT_MIN_SPACE_RATIO:
        return (Orthogonal.TEXT, Semantic.FREE_TEXT), "R7 texte libre", frozenset()
    return (Orthogonal.TEXT, Semantic.UNKNOWN), "R8 non expliqué", frozenset()


def infer_column(
    table: str,
    column: str,
    values: Sequence[str | None],
    *,
    sample_size: int = SAMPLE_SIZE,
    seed: int = SAMPLE_SEED,
) -> ColumnInference:
    """Propose sur un échantillon, puis contrôle toutes les valeurs non vides."""
    indexed = _non_empty(values)
    non_empty = [v for _, v in indexed]
    rng = random.Random(f"{seed}:{table}.{column}")
    sample = rng.sample(non_empty, min(sample_size, len(non_empty)))

    if (table, column) in HUMAN_OVERRIDES:
        hypothesis, rule = HUMAN_OVERRIDES[(table, column)], "C3 décision humaine"
        categories = frozenset(non_empty)
    else:
        hypothesis, rule, categories = propose(column, sample)
    # Les catégories proposées sur l'échantillon sont complétées par la source
    # seulement si leur nombre reste limité ; sinon les nouvelles valeurs contredisent.
    if hypothesis[1] is Semantic.CATEGORIAL:
        full = frozenset(non_empty)
        if len(full) <= MAX_CATEGORIES:
            categories = full

    contradictions = [(i, v) for i, v in indexed if not is_compatible(v, hypothesis, categories)]
    pair, needs_review, reason = hypothesis, False, ""
    if contradictions:
        pair, needs_review = (Orthogonal.TEXT, Semantic.UNKNOWN), True
        reason = (
            f"C2 {len(contradictions)} valeur(s) contradictoire(s) avec "
            f"{hypothesis[0]}/{hypothesis[1]} : formats mélangés, validation humaine requise"
        )
    elif hypothesis[1] is Semantic.UNKNOWN:
        needs_review, reason = True, "R8 aucune règle n'explique la colonne : validation humaine requise"

    examples = tuple(dict.fromkeys(non_empty))[:3]
    return ColumnInference(
        table=table,
        column=column,
        orthogonal=pair[0],
        semantic=pair[1],
        hypothesis=hypothesis,
        rule=rule,
        examples=examples,
        total=len(values),
        non_empty=len(non_empty),
        compatible=len(non_empty) - len(contradictions),
        contradiction_count=len(contradictions),
        contradictions=tuple(contradictions[:MAX_CONTRADICTION_EXAMPLES]),
        categories=categories if pair[1] is Semantic.CATEGORIAL else frozenset(),
        needs_review=needs_review,
        reason=reason,
    )


def infer_table(table: str, columns: Mapping[str, Sequence[str | None]]) -> list[ColumnInference]:
    return [infer_column(table, name, values) for name, values in columns.items()]


def row_type_columns(inferences: Iterable[ColumnInference]) -> dict[str, str]:
    """Valeurs ``<nom>__orthogonal`` / ``<nom>__semantic`` à répéter sur chaque ligne."""
    row: dict[str, str] = {}
    for inference in inferences:
        row[inference.column + ORTHOGONAL_SUFFIX] = inference.orthogonal.value
        row[inference.column + SEMANTIC_SUFFIX] = inference.semantic.value
    return row


# --- Lecture des sources (valeurs brutes, aucune instruction SQL exécutée) ------

CSV_SOURCES: Final = {
    "telemetry": "telemetry.csv",
    "releves_incidents": "releves_incidents.csv",
}
SQL_SOURCE: Final = "machine.sql"


def read_csv_columns(path: Path) -> dict[str, list[str | None]]:
    with path.open(encoding="utf-8-sig", newline="") as f:
        reader = csv.reader(f)
        header = next(reader)
        columns: dict[str, list[str | None]] = {name: [] for name in header}
        for row in reader:
            if not row:
                continue
            for name, value in zip(header, row + [None] * (len(header) - len(row))):
                columns[name].append(value)
    return columns


def _literal_text(node: exp.Expression) -> str | None:
    """Texte brut d'une valeur d'INSERT : ``NULL`` → ``None``, littéral → sa chaîne."""
    if isinstance(node, exp.Null):
        return None
    if isinstance(node, exp.Literal):
        return node.this
    return node.sql(dialect="postgres")


@dataclass(frozen=True, slots=True)
class SqlInsert:
    """Un ``INSERT ... VALUES`` lu statiquement (jamais exécuté)."""

    table: str
    columns: tuple[str, ...]
    rows: tuple[tuple[str | None, ...], ...]


def read_sql_insert_statements(path: Path) -> list[SqlInsert]:
    """Analyse sqlglot (dialecte PostgreSQL) des ``INSERT`` ; aucune instruction exécutée."""
    inserts: list[SqlInsert] = []
    for statement in sqlglot.parse(path.read_text("utf-8"), read="postgres"):
        if not isinstance(statement, exp.Insert):
            continue
        target = statement.this
        if not isinstance(target, exp.Schema) or not isinstance(statement.expression, exp.Values):
            raise ValueError(f"{path.name} : INSERT sans liste de colonnes ou sans VALUES")
        inserts.append(
            SqlInsert(
                table=statement.find(exp.Table).name,
                columns=tuple(c.name for c in target.expressions),
                rows=tuple(
                    tuple(_literal_text(node) for node in row.expressions)
                    for row in statement.expression.expressions
                ),
            )
        )
    return inserts


def read_sql_inserts(path: Path) -> dict[str, dict[str, list[str | None]]]:
    tables: dict[str, dict[str, list[str | None]]] = {}
    for insert in read_sql_insert_statements(path):
        columns = tables.setdefault(insert.table, {n: [] for n in insert.columns})
        for row in insert.rows:
            for name, value in zip(insert.columns, row):
                columns[name].append(value)
    return tables


def read_sources(datas_dir: Path) -> dict[str, dict[str, list[str | None]]]:
    """Valeurs brutes par table logique et par colonne, dans l'ordre de ``SOURCE_COLUMNS``."""
    sources = {table: read_csv_columns(datas_dir / name) for table, name in CSV_SOURCES.items()}
    sources |= read_sql_inserts(datas_dir / SQL_SOURCE)
    for table, expected in SOURCE_COLUMNS.items():
        if tuple(sources.get(table, ())) != expected:
            raise ValueError(f"{table} : colonnes source différentes du modèle Bronze")
    return {table: sources[table] for table in SOURCE_COLUMNS}


def infer_sources(datas_dir: Path) -> dict[str, list[ColumnInference]]:
    return {table: infer_table(table, cols) for table, cols in read_sources(datas_dir).items()}


__all__ = [
    "HUMAN_OVERRIDES",
    "RULESET_VERSION",
    "ColumnInference",
    "Orthogonal",
    "Semantic",
    "SqlInsert",
    "infer_column",
    "infer_sources",
    "infer_table",
    "is_compatible",
    "propose",
    "read_csv_columns",
    "read_sources",
    "read_sql_insert_statements",
    "row_type_columns",
]
