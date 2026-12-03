"""Record enrichment attempts and preserve titles referenced by retained events."""

from alembic import op

revision = "0015_article_operations"
down_revision = "0014_article_metadata"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.execute("""
        ALTER TABLE article_enrichment_slots
            ADD COLUMN attempts integer NOT NULL DEFAULT 1,
            ADD COLUMN slot_urls integer,
            ADD COLUMN slot_records integer,
            ADD COLUMN titled_urls integer,
            ADD COLUMN titled_records integer,
            ADD COLUMN download_bytes integer NOT NULL DEFAULT 0;
        CREATE INDEX idx_raw_source_url_key ON raw_events (md5(btrim(raw_payload->>'SOURCEURL')))
            WHERE (raw_payload->>'SOURCEURL') IS NOT NULL;
        DO $$ BEGIN
            IF EXISTS (SELECT FROM pg_roles WHERE rolname = 'gnm_ingest') THEN
                REVOKE SELECT, INSERT, UPDATE, DELETE ON article_metadata, article_enrichment_slots FROM gnm_ingest;
            END IF;
            IF EXISTS (SELECT FROM pg_roles WHERE rolname = 'gnm_article') THEN
                GRANT SELECT ON raw_events, gdelt_export_checkpoints TO gnm_article;
                GRANT SELECT, INSERT, UPDATE, DELETE ON article_metadata, article_enrichment_slots TO gnm_article;
            END IF;
        END $$;
    """)


def downgrade() -> None:
    op.drop_index("idx_raw_source_url_key", table_name="raw_events")
    op.execute("""
        DO $$ BEGIN
            IF EXISTS (SELECT FROM pg_roles WHERE rolname = 'gnm_ingest') THEN
                GRANT SELECT, INSERT, UPDATE, DELETE ON article_metadata, article_enrichment_slots TO gnm_ingest;
            END IF;
            IF EXISTS (SELECT FROM pg_roles WHERE rolname = 'gnm_article') THEN
                REVOKE SELECT ON raw_events, gdelt_export_checkpoints FROM gnm_article;
                REVOKE SELECT, INSERT, UPDATE, DELETE ON article_metadata, article_enrichment_slots FROM gnm_article;
            END IF;
        END $$;
        ALTER TABLE article_enrichment_slots
            DROP COLUMN attempts, DROP COLUMN slot_urls, DROP COLUMN slot_records,
            DROP COLUMN titled_urls, DROP COLUMN titled_records, DROP COLUMN download_bytes;
    """)
