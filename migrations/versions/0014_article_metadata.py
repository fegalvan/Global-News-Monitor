"""Keep matched GDELT page titles and independent enrichment progress."""

from alembic import op

revision = "0014_article_metadata"
down_revision = "0013_world_map"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.execute("""
        CREATE TABLE article_metadata (
            url_key text PRIMARY KEY,
            url text NOT NULL CHECK (length(url) BETWEEN 1 AND 4096),
            title text NOT NULL CHECK (length(title) BETWEEN 1 AND 500),
            language text CHECK (language ~ '^[a-z]{2,3}$'),
            metadata_slot timestamptz NOT NULL,
            event_export timestamptz NOT NULL,
            title_search tsvector GENERATED ALWAYS AS (to_tsvector('simple', title)) STORED,
            CHECK (url_key = md5(url))
        );
        CREATE INDEX article_metadata_retention ON article_metadata (event_export);
        CREATE TABLE article_enrichment_slots (
            export_slot timestamptz PRIMARY KEY,
            tried_at timestamptz NOT NULL,
            status text NOT NULL CHECK (status IN ('completed', 'unavailable', 'failed')),
            matched_urls integer NOT NULL CHECK (matched_urls >= 0)
        );
        DO $$ BEGIN
            IF EXISTS (SELECT FROM pg_roles WHERE rolname = 'gnm_api') THEN
                GRANT SELECT ON article_metadata TO gnm_api;
            END IF;
            IF EXISTS (SELECT FROM pg_roles WHERE rolname = 'gnm_ingest') THEN
                GRANT SELECT, INSERT, UPDATE, DELETE ON article_metadata, article_enrichment_slots TO gnm_ingest;
            END IF;
        END $$;
    """)


def downgrade() -> None:
    op.drop_table("article_enrichment_slots")
    op.drop_table("article_metadata")
