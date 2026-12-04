"""Keep compact country-profile data beside the retained event records."""

from alembic import op


revision = "0016_country_profile"
down_revision = "0015_article_operations"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.execute(r"""
        LOCK TABLE raw_events, normalized_events IN SHARE ROW EXCLUSIVE MODE;

        CREATE FUNCTION country_profile_source_host(source_url text) RETURNS text
        LANGUAGE sql IMMUTABLE STRICT SET search_path = pg_catalog AS $$
            SELECT lower(substring(btrim(source_url)
                from '(?i)^https?://([a-z0-9.-]+)(?::[0-9]{1,5})?(?:[/;?#]|$)'))
        $$;
        REVOKE ALL ON FUNCTION country_profile_source_host(text) FROM PUBLIC;

        CREATE TABLE event_country_profile (
            raw_event_id bigint NOT NULL,
            event_time_utc timestamptz,
            country_code text,
            primary_category text NOT NULL,
            location_name text,
            source_host text
        );
        INSERT INTO event_country_profile
        SELECT n.raw_event_id, n.event_time_utc, n.country_code, n.primary_category,
               nullif(r.action_geo_full_name, ''), country_profile_source_host(r.raw_payload ->> 'SOURCEURL')
        FROM normalized_events n JOIN raw_events r ON r.id = n.raw_event_id;

        ALTER TABLE event_country_profile ADD PRIMARY KEY (raw_event_id);
        ALTER TABLE event_country_profile ADD FOREIGN KEY (raw_event_id)
            REFERENCES normalized_events(raw_event_id) ON UPDATE CASCADE ON DELETE CASCADE;
        CREATE INDEX idx_country_profile_window ON event_country_profile (country_code, event_time_utc);

        CREATE FUNCTION refresh_country_profile() RETURNS trigger
        LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, public, pg_temp AS $$
        BEGIN
            INSERT INTO public.event_country_profile AS profile
            SELECT n.raw_event_id, n.event_time_utc, n.country_code, n.primary_category,
                   nullif(r.action_geo_full_name, ''), public.country_profile_source_host(r.raw_payload ->> 'SOURCEURL')
            FROM profile_rows n JOIN public.raw_events r ON r.id = n.raw_event_id
            ON CONFLICT (raw_event_id) DO UPDATE SET
                event_time_utc = excluded.event_time_utc,
                country_code = excluded.country_code,
                primary_category = excluded.primary_category,
                location_name = excluded.location_name,
                source_host = excluded.source_host
            WHERE (profile.event_time_utc, profile.country_code, profile.primary_category,
                   profile.location_name, profile.source_host) IS DISTINCT FROM
                  (excluded.event_time_utc, excluded.country_code, excluded.primary_category,
                   excluded.location_name, excluded.source_host);
            RETURN NULL;
        END
        $$;
        REVOKE ALL ON FUNCTION refresh_country_profile() FROM PUBLIC;
        CREATE TRIGGER country_profile_insert AFTER INSERT ON normalized_events
            REFERENCING NEW TABLE AS profile_rows FOR EACH STATEMENT EXECUTE FUNCTION refresh_country_profile();
        CREATE TRIGGER country_profile_update AFTER UPDATE ON normalized_events
            REFERENCING NEW TABLE AS profile_rows FOR EACH STATEMENT EXECUTE FUNCTION refresh_country_profile();

        CREATE FUNCTION refresh_country_profile_source() RETURNS trigger
        LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, public, pg_temp AS $$
        BEGIN
            UPDATE public.event_country_profile SET
                location_name = nullif(NEW.action_geo_full_name, ''),
                source_host = public.country_profile_source_host(NEW.raw_payload ->> 'SOURCEURL')
            WHERE raw_event_id = NEW.id;
            RETURN NULL;
        END
        $$;
        REVOKE ALL ON FUNCTION refresh_country_profile_source() FROM PUBLIC;
        CREATE TRIGGER country_profile_source_update AFTER UPDATE OF action_geo_full_name, raw_payload ON raw_events
            FOR EACH ROW WHEN ((OLD.action_geo_full_name, OLD.raw_payload ->> 'SOURCEURL') IS DISTINCT FROM
                                (NEW.action_geo_full_name, NEW.raw_payload ->> 'SOURCEURL'))
            EXECUTE FUNCTION refresh_country_profile_source();

        DO $$ BEGIN
            IF EXISTS (SELECT FROM pg_roles WHERE rolname = 'gnm_api') THEN
                GRANT SELECT ON event_country_profile TO gnm_api;
            END IF;
        END $$;
        ANALYZE event_country_profile;
    """)


def downgrade() -> None:
    op.execute("""
        DROP TRIGGER country_profile_source_update ON raw_events;
        DROP TRIGGER country_profile_update ON normalized_events;
        DROP TRIGGER country_profile_insert ON normalized_events;
        DROP FUNCTION refresh_country_profile_source();
        DROP FUNCTION refresh_country_profile();
        DROP TABLE event_country_profile;
        DROP FUNCTION country_profile_source_host(text);
    """)
