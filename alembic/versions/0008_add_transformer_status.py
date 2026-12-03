"""add transformer status

Revision ID: 0008_add_transformer_status
Revises: 0007_pv_plants_transformer_fk
Create Date: 2026-12-03 13:47:51.203621

"""
from typing import Sequence, Union

from alembic import op
import sqlalchemy as sa


# revision identifiers, used by Alembic.
revision: str = '0008_add_transformer_status'
down_revision: Union[str, Sequence[str], None] = '0007_pv_plants_transformer_fk'
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


transformer_status_enum = sa.Enum("RED", "ORANGE", "GREEN", name="transformer_status")

def upgrade() -> None:
    """Upgrade schema."""
    transformer_status_enum.create(op.get_bind(), checkfirst=True)
    op.add_column(
        "substation_transformers",
        sa.Column(
            "status",
            transformer_status_enum,
            nullable=True,
            comment="Margin status indicator from DEDDIE (RED, ORANGE, GREEN)",
        ),
    )


def downgrade() -> None:
    """Downgrade schema."""
    op.drop_column("substation_transformers", "status")
    transformer_status_enum.drop(op.get_bind(), checkfirst=True)
