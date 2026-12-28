"""ingestion batch registry

Remplace le registre par fichier de 0001 par un registre par exécution :
``status``, ``started_at``, ``ended_at``, ``total_duration`` (secondes) et
``sources_summary`` (JSONB, une entrée par structure). Le ``batch_id`` est généré
en Python (``uuid4()``), plus par défaut côté base.

Prérequis : ``bronze.ingestion_batch`` doit être vide (colonnes NOT NULL ajoutées
sans valeur par défaut). C'est le cas tant qu'aucune ingestion n'a tourné en 0001.

Revision ID: 0002
Revises: 0001
Create Date: 2026-12-22 15:23:28.464987

"""
from typing import Sequence, Union

from alembic import op
import sqlalchemy as sa
from sqlalchemy.dialects import postgresql

# revision identifiers, used by Alembic.
revision: str = '0002'
down_revision: Union[str, Sequence[str], None] = '0001'
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None

STATUSES = ("RUNNING", "SUCCEEDED", "PARTIAL", "FAILED")


def upgrade() -> None:
    """Upgrade schema."""
    op.alter_column('ingestion_batch', 'batch_id', server_default=None, schema='bronze')
    op.alter_column('ingestion_batch', 'started_at', server_default=None, schema='bronze')
    # Supprime aussi la contrainte ck_ingestion_batch_record_count.
    for column in ('finished_at', 'source_file', 'source_sha256', 'target_table',
                   'source_encoding', 'record_count', 'source_size_bytes'):
        op.drop_column('ingestion_batch', column, schema='bronze')
    op.add_column('ingestion_batch', sa.Column('status', sa.Text(), nullable=False), schema='bronze')
    op.add_column('ingestion_batch', sa.Column('ended_at', sa.DateTime(timezone=True), nullable=True), schema='bronze')
    op.add_column('ingestion_batch', sa.Column('total_duration', sa.Numeric(precision=12, scale=3), nullable=True), schema='bronze')
    op.add_column('ingestion_batch', sa.Column('sources_summary', postgresql.JSONB(astext_type=sa.Text()), server_default=sa.text("'{}'::jsonb"), nullable=False), schema='bronze')
    op.create_check_constraint(
        op.f('ck_ingestion_batch_status'), 'ingestion_batch',
        "status IN (" + ", ".join(f"'{s}'" for s in STATUSES) + ")", schema='bronze',
    )
    op.create_check_constraint(
        op.f('ck_ingestion_batch_total_duration'), 'ingestion_batch',
        'total_duration IS NULL OR total_duration >= 0', schema='bronze',
    )
    op.create_check_constraint(
        op.f('ck_ingestion_batch_ended_at_iff_finished'), 'ingestion_batch',
        "(status = 'RUNNING') = (ended_at IS NULL)", schema='bronze',
    )


def downgrade() -> None:
    """Downgrade schema. Échoue si des lots existent (colonnes NOT NULL sans défaut)."""
    for name in ('ck_ingestion_batch_ended_at_iff_finished', 'ck_ingestion_batch_total_duration',
                 'ck_ingestion_batch_status'):
        op.drop_constraint(op.f(name), 'ingestion_batch', type_='check', schema='bronze')
    for column in ('sources_summary', 'total_duration', 'ended_at', 'status'):
        op.drop_column('ingestion_batch', column, schema='bronze')
    op.add_column('ingestion_batch', sa.Column('source_file', sa.TEXT(), nullable=False), schema='bronze')
    op.add_column('ingestion_batch', sa.Column('target_table', sa.TEXT(), nullable=False), schema='bronze')
    op.add_column('ingestion_batch', sa.Column('source_size_bytes', sa.BIGINT(), nullable=False), schema='bronze')
    op.add_column('ingestion_batch', sa.Column('source_sha256', sa.CHAR(length=64), nullable=False), schema='bronze')
    op.add_column('ingestion_batch', sa.Column('source_encoding', sa.TEXT(), nullable=False), schema='bronze')
    op.add_column('ingestion_batch', sa.Column('record_count', sa.INTEGER(), nullable=True), schema='bronze')
    op.add_column('ingestion_batch', sa.Column('finished_at', postgresql.TIMESTAMP(timezone=True), nullable=True), schema='bronze')
    op.create_check_constraint(
        op.f('ck_ingestion_batch_record_count'), 'ingestion_batch',
        'record_count IS NULL OR record_count >= 0', schema='bronze',
    )
    op.alter_column('ingestion_batch', 'started_at', server_default=sa.text('now()'), schema='bronze')
    op.alter_column('ingestion_batch', 'batch_id', server_default=sa.text('gen_random_uuid()'), schema='bronze')
