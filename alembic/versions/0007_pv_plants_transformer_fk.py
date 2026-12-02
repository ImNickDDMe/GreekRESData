"""replace pv_plants.substation with substation_id and transformer_id FKs

Revision ID: 0007_pv_plants_transformer_fk
Revises: 0006_create_substations
Create Date: 2026-12-02 22:44:00.000000

"""
from typing import Sequence, Union

from alembic import op
import sqlalchemy as sa


# revision identifiers, used by Alembic.
revision: str = "0007_pv_plants_transformer_fk"
down_revision: Union[str, Sequence[str], None] = "0006_create_substations"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    """Replace pv_plants.substation with integer FKs to substations and substation_transformers."""
    op.drop_index("ix_pv_plants_substation", table_name="pv_plants")
    op.drop_column("pv_plants", "substation")

    op.add_column(
        "pv_plants",
        sa.Column(
            "substation_id",
            sa.Integer(),
            nullable=True,
            comment="Connected HV/MV substation FK (substations.id)",
        ),
    )
    op.add_column(
        "pv_plants",
        sa.Column(
            "transformer_id",
            sa.Integer(),
            nullable=True,
            comment="Connected HV/MV transformer FK (substation_transformers.id)",
        ),
    )
    op.create_foreign_key(
        "pv_plants_substation_id_fkey",
        "pv_plants",
        "substations",
        ["substation_id"],
        ["id"],
        ondelete="SET NULL",
    )
    op.create_foreign_key(
        "pv_plants_transformer_id_fkey",
        "pv_plants",
        "substation_transformers",
        ["transformer_id"],
        ["id"],
        ondelete="SET NULL",
    )
    op.create_index("ix_pv_plants_substation_id", "pv_plants", ["substation_id"], unique=False)
    op.create_index("ix_pv_plants_transformer_id", "pv_plants", ["transformer_id"], unique=False)


def downgrade() -> None:
    """Restore pv_plants.substation and drop substation_id/transformer_id FKs."""
    op.drop_index("ix_pv_plants_transformer_id", table_name="pv_plants")
    op.drop_index("ix_pv_plants_substation_id", table_name="pv_plants")
    op.drop_constraint("pv_plants_transformer_id_fkey", "pv_plants", type_="foreignkey")
    op.drop_constraint("pv_plants_substation_id_fkey", "pv_plants", type_="foreignkey")
    op.drop_column("pv_plants", "transformer_id")
    op.drop_column("pv_plants", "substation_id")

    op.add_column(
        "pv_plants",
        sa.Column(
            "substation",
            sa.String(),
            nullable=True,
            comment="Connected HV/MV substation from DEDDIE (Υποσταθμός ΥΤ / ΜΤ)",
        ),
    )
    op.create_index("ix_pv_plants_substation", "pv_plants", ["substation"], unique=False)
