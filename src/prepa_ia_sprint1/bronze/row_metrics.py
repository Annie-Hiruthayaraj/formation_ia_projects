"""Empreinte et complétude d'une ligne source Bronze : fonctions pures.

Les deux fonctions reçoivent **uniquement** les valeurs source de la ligne, dans
l'ordre des colonnes de ``SOURCE_COLUMNS`` : ni ``batch_id``, ni
``source_record_index``, ni les colonnes ``__orthogonal`` / ``__semantic``.

- ``checksum_row`` : SHA-256 hexadécimal (64 caractères minuscules, compatible avec
  ``row_checksum CHAR(64)``) de ``json.dumps(values, ensure_ascii=False,
  separators=(",", ":"))`` encodé en UTF-8. JSON garde distincts ``None`` (``null``),
  ``""``, ``"0"``, ``"001"`` et ``"NULL"`` ; l'ordre des valeurs compte.
- ``completeness`` : part des champs source non vides, arrondie à 5 décimales pour
  ``completeness_ratio NUMERIC(6,5)``. Est vide : ``None`` ou ``""`` seulement ;
  ``"0"``, ``"NULL"`` ou ``" "`` sont des valeurs présentes (aucune interprétation).
  La complétude compte des champs présents ; elle ne dit rien de l'importance d'un
  champ manquant.
"""

import hashlib
import json
from decimal import ROUND_HALF_EVEN, Decimal
from typing import Final

COMPLETENESS_QUANTUM: Final = Decimal("0.00001")  # NUMERIC(6,5)
# Version de l'algorithme d'empreinte : à changer si la sérialisation change.
CHECKSUM_VERSION: Final = "sha256-json-v1"
CHECKSUM_DESCRIPTION: Final = (
    'SHA-256 hexadécimal de json.dumps(valeurs source ordonnées, ensure_ascii=False, '
    'separators=(",", ":")) encodé en UTF-8 ; ni batch_id ni colonnes de types'
)


def _check_values(values: list[str | None]) -> None:
    if not isinstance(values, list):
        raise TypeError(f"values doit être une list, reçu {type(values).__name__}")
    for position, value in enumerate(values):
        if value is not None and not isinstance(value, str):
            raise TypeError(
                f"valeur {position} : str ou None attendu, reçu {type(value).__name__} "
                "(une valeur source n'est jamais convertie)"
            )


def checksum_row(values: list[str | None]) -> str:
    """SHA-256 hexadécimal de la liste ordonnée des valeurs source brutes."""
    _check_values(values)
    payload = json.dumps(values, ensure_ascii=False, separators=(",", ":"))
    return hashlib.sha256(payload.encode("utf-8")).hexdigest()


def is_empty(value: str | None) -> bool:
    return value is None or value == ""


def completeness(values: list[str | None]) -> Decimal:
    """Champs source non vides / champs source, arrondi à 5 décimales."""
    _check_values(values)
    if not values:
        raise ValueError("complétude indéfinie pour une ligne sans champ source")
    present = sum(not is_empty(value) for value in values)
    return (Decimal(present) / Decimal(len(values))).quantize(
        COMPLETENESS_QUANTUM, rounding=ROUND_HALF_EVEN
    )


__all__ = ["CHECKSUM_DESCRIPTION", "CHECKSUM_VERSION", "checksum_row", "completeness", "is_empty"]
