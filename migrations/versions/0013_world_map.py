"""Cache retained worldwide two-degree cells by UTC hour."""

from alembic import op

revision = "0013_world_map"
down_revision = "0012_category_quality"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.execute("""
        LOCK TABLE normalized_events IN SHARE ROW EXCLUSIVE MODE;
        CREATE TABLE event_world_cells (
            hour_utc timestamptz NOT NULL,
            y smallint NOT NULL,
            x smallint NOT NULL,
            event_count bigint NOT NULL,
            latitude_sum numeric NOT NULL,
            longitude_sum numeric NOT NULL,
            PRIMARY KEY (hour_utc, y, x)
        );
        CREATE INDEX event_world_cells_empty ON event_world_cells (event_count)
            WHERE event_count = 0;
        INSERT INTO event_world_cells
        SELECT date_trunc('hour', event_time_utc, 'UTC'),
               least(floor((latitude + 90) / 2), 89),
               least(floor((longitude + 180) / 2), 179),
               count(*), sum(latitude), sum(longitude)
        FROM normalized_events
        WHERE event_time_utc IS NOT NULL AND latitude IS NOT NULL AND longitude IS NOT NULL
        GROUP BY 1, 2, 3;
        CREATE FUNCTION adjust_event_world_cells() RETURNS trigger
        LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, public, pg_temp AS $$
        DECLARE
            direction int := TG_ARGV[0]::int;
        BEGIN
            INSERT INTO public.event_world_cells AS cells
            SELECT date_trunc('hour', event_time_utc, 'UTC'),
                   least(floor((latitude + 90) / 2), 89),
                   least(floor((longitude + 180) / 2), 179),
                   direction * count(*), direction * sum(latitude), direction * sum(longitude)
            FROM map_rows
            WHERE event_time_utc IS NOT NULL AND latitude IS NOT NULL AND longitude IS NOT NULL
            GROUP BY 1, 2, 3 ORDER BY 1, 2, 3
            ON CONFLICT (hour_utc, y, x) DO UPDATE SET
                event_count = cells.event_count + excluded.event_count,
                latitude_sum = cells.latitude_sum + excluded.latitude_sum,
                longitude_sum = cells.longitude_sum + excluded.longitude_sum;
            IF direction < 0 THEN
                DELETE FROM public.event_world_cells WHERE event_count = 0;
            END IF;
            RETURN NULL;
        END
        $$;
        REVOKE ALL ON FUNCTION adjust_event_world_cells() FROM PUBLIC;
        CREATE TRIGGER world_cells_insert AFTER INSERT ON normalized_events
            REFERENCING NEW TABLE AS map_rows FOR EACH STATEMENT EXECUTE FUNCTION adjust_event_world_cells('1');
        CREATE TRIGGER world_cells_delete AFTER DELETE ON normalized_events
            REFERENCING OLD TABLE AS map_rows FOR EACH STATEMENT EXECUTE FUNCTION adjust_event_world_cells('-1');
        CREATE TRIGGER world_cells_update_add AFTER UPDATE ON normalized_events
            REFERENCING NEW TABLE AS map_rows FOR EACH STATEMENT EXECUTE FUNCTION adjust_event_world_cells('1');
        CREATE TRIGGER world_cells_update_remove AFTER UPDATE ON normalized_events
            REFERENCING OLD TABLE AS map_rows FOR EACH STATEMENT EXECUTE FUNCTION adjust_event_world_cells('-1');
        DO $$ BEGIN
            IF EXISTS (SELECT FROM pg_roles WHERE rolname = 'gnm_api') THEN
                GRANT SELECT ON event_world_cells TO gnm_api;
            END IF;
        END $$;
    """)


def downgrade() -> None:
    for change in ("insert", "delete", "update_add", "update_remove"):
        op.execute(f"DROP TRIGGER world_cells_{change} ON normalized_events")
    op.execute("DROP FUNCTION adjust_event_world_cells()")
    op.drop_table("event_world_cells")
