"""create transformer_curtailments hypertable

Revision ID: 0011_transformer_curtailments
Revises: 0010_generalize_res_plants
Create Date: 2026-12-04 22:35:00.000000

"""
from typing import Sequence, Union

from alembic import op
import sqlalchemy as sa
from sqlalchemy.dialects import postgresql


# revision identifiers, used by Alembic.
revision: str = "0011_transformer_curtailments"
down_revision: Union[str, Sequence[str], None] = "0010_generalize_res_plants"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    """Create transformer_curtailments TimescaleDB hypertable."""
    op.create_table(
        "transformer_curtailments",
        sa.Column(
            "transformer_id",
            sa.Integer(),
            nullable=False,
            comment="Identifying FK to substation_transformers.id",
        ),
        sa.Column(
            "ts",
            sa.DateTime(timezone=True),
            nullable=False,
            comment="UTC start timestamp of the 15-minute interval",
        ),
        sa.Column(
            "substation_id",
            sa.Integer(),
            nullable=False,
            comment="FK to substations.id",
        ),
        sa.Column(
            "curtailed_power_mw",
            postgresql.REAL(),
            nullable=False,
            comment="Total installed RES power curtailed on this transformer during the interval (MW)",
        ),
        sa.Column(
            "curtailed_plant_count",
            sa.Integer(),
            server_default="0",
            nullable=False,
            comment="Number of RES plants curtailed on this transformer during the interval",
        ),
        sa.ForeignKeyConstraint(["transformer_id"], ["substation_transformers.id"], ondelete="CASCADE"),
        sa.ForeignKeyConstraint(["substation_id"], ["substations.id"], ondelete="CASCADE"),
        sa.PrimaryKeyConstraint("transformer_id", "ts"),
    )
    op.create_index("ix_transformer_curtailments_ts", "transformer_curtailments", ["ts"], unique=False)
    op.create_index(
        "ix_transformer_curtailments_substation_id",
        "transformer_curtailments",
        ["substation_id"],
        unique=False,
    )

    # Convert transformer_curtailments into a TimescaleDB hypertable partitioned by ts.
    # create_default_indexes => FALSE keeps indexes strictly in sync with SQLAlchemy metadata.
    op.execute(
        """
        SELECT create_hypertable(
            'transformer_curtailments',
            by_range('ts', INTERVAL '3 months'),
            create_default_indexes => FALSE
        )
        """
    )


def downgrade() -> None:
    """Drop transformer_curtailments hypertable."""
    op.drop_index("ix_transformer_curtailments_substation_id", table_name="transformer_curtailments")
    op.drop_index("ix_transformer_curtailments_ts", table_name="transformer_curtailments")
    op.drop_table("transformer_curtailments")
