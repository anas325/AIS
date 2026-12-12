-- Region drawn on the Grafana vessel maps. The feed (AIS_BOUNDING_BOXES) can cover the whole world
-- while the maps only show ships, and port geofences, inside these boxes; every other panel keeps the
-- whole feed. Filled from GRAFANA_MAP_BOUNDING_BOXES (same JSON as AIS_BOUNDING_BOXES:
-- [[[lat_min, lon_min], [lat_max, lon_max]], ...]) by the compose service `grafana-db-role` on every
-- start, after grafana_reader.sql, with psql variables :reader and :map_boxes.

CREATE SCHEMA IF NOT EXISTS serving;
CREATE TABLE IF NOT EXISTS serving.map_bounds (
    lat_lo double precision NOT NULL,
    lat_hi double precision NOT NULL,
    lon_lo double precision NOT NULL,
    lon_hi double precision NOT NULL
);

BEGIN;
DELETE FROM serving.map_bounds;
INSERT INTO serving.map_bounds (lat_lo, lat_hi, lon_lo, lon_hi)
SELECT least((b->0->>0)::float8, (b->1->>0)::float8),
       greatest((b->0->>0)::float8, (b->1->>0)::float8),
       least((b->0->>1)::float8, (b->1->>1)::float8),
       greatest((b->0->>1)::float8, (b->1->>1)::float8)
FROM jsonb_array_elements(:'map_boxes'::jsonb) AS b;
COMMIT;

SELECT format('GRANT SELECT ON serving.map_bounds TO %I', :'reader') \gexec
SELECT count(*) AS map_boxes FROM serving.map_bounds;
