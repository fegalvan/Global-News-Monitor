"""Add optional GKG context without rewriting old title rows."""

from alembic import op


revision = "0017_gkg_context"
down_revision = "0016_country_profile"
branch_labels = None
depends_on = None


def upgrade() -> None:
    # NOT VALID skips a scan of existing rows, all of which start as NULL.
    # New writes still have to satisfy the bounds.
    op.execute("""
        ALTER TABLE article_metadata
            ADD COLUMN gkg_slot timestamptz,
            ADD COLUMN gkg_tone real,
            ADD COLUMN gkg_theme_mask smallint,
            ADD CONSTRAINT gkg_tone_range CHECK (gkg_tone BETWEEN -100 AND 100) NOT VALID,
            ADD CONSTRAINT gkg_theme_range CHECK (gkg_theme_mask BETWEEN 0 AND 4095) NOT VALID
    """)


def downgrade() -> None:
    op.execute("""
        ALTER TABLE article_metadata
            DROP COLUMN gkg_theme_mask, DROP COLUMN gkg_tone, DROP COLUMN gkg_slot
    """)
