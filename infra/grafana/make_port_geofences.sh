#!/usr/bin/env bash
# Writes the port geofences drawn on the Grafana vessel maps, as GeoJSON circles in km:
#   infra/grafana/maps/port-geofences-gold.geojson  radius per harbor size (dim_port.geofence_radius_km, as dbt uses)
#   infra/grafana/maps/port-geofences-live.geojson  flat GEOFENCE_RADIUS_KM (default 5, as the streaming job uses)
# Grafana serves that folder at public/maps/ais/ (see docker-compose.yml). Needs Postgres up and
# analytics.dim_port built by dbt. Only ports inside AIS_BOUNDING_BOXES are written. Ports rarely
# change: rerun after a dbt run that changes ports or radii, or after changing the bounding boxes.
# Usage, from anywhere in the repo on the host running the stack: infra/grafana/make_port_geofences.sh
set -euo pipefail
cd "$(dirname "$0")/../.."

env_get() { grep -E "^$1=" .env 2>/dev/null | tail -1 | cut -d= -f2- | sed -e "s/^['\"]//" -e "s/['\"]\$//" || true; }

PG_USER="${POSTGRES_USER:-$(env_get POSTGRES_USER)}"
BOXES="${AIS_BOUNDING_BOXES:-$(env_get AIS_BOUNDING_BOXES)}"
BOXES="${BOXES:-[[[-90, -180], [90, 180]]]}"
LIVE_RADIUS="${GEOFENCE_RADIUS_KM:-$(env_get GEOFENCE_RADIUS_KM)}"
LIVE_RADIUS="${LIVE_RADIUS:-5}"
OUT=infra/grafana/maps
mkdir -p "$OUT"

# $1: SQL for the radius in km (a dim_port column or a number), $2: output file name
generate() {
  docker compose exec -T postgres psql -U "$PG_USER" -d ais -At -v ON_ERROR_STOP=1 \
    -v boxes="$BOXES" -v radius="$1" >"$OUT/$2.tmp" <<'SQL'
WITH boxes AS (
    SELECT least((b->0->>0)::float8, (b->1->>0)::float8)    AS lat_lo,
           greatest((b->0->>0)::float8, (b->1->>0)::float8) AS lat_hi,
           least((b->0->>1)::float8, (b->1->>1)::float8)    AS lon_lo,
           greatest((b->0->>1)::float8, (b->1->>1)::float8) AS lon_hi
    FROM jsonb_array_elements(:'boxes'::jsonb) AS b
), ports AS (
    SELECT d.port_id, d.port_name, d.harbor_size, d.lat, d.lon, (:radius)::float8 AS radius_km
    FROM analytics.dim_port AS d
    WHERE d.lat IS NOT NULL AND d.lon IS NOT NULL
      AND EXISTS (SELECT 1 FROM boxes
                  WHERE d.lat BETWEEN lat_lo AND lat_hi AND d.lon BETWEEN lon_lo AND lon_hi)
), rings AS (
    -- 36-segment circle; km to degrees as in the geofence prefilter (111 km per degree of latitude).
    SELECT port_id,
           json_agg(json_build_array(
               round((lon + radius_km / (111.32 * greatest(cos(radians(lat)), 0.01)) * cos(radians(a)))::numeric, 5),
               round((lat + radius_km / 111.32 * sin(radians(a)))::numeric, 5)
           ) ORDER BY a) AS ring
    FROM ports CROSS JOIN generate_series(0, 360, 10) AS a
    GROUP BY port_id
)
SELECT json_build_object('type', 'FeatureCollection', 'features', COALESCE(json_agg(json_build_object(
    'type', 'Feature',
    'properties', json_build_object('port', p.port_name, 'harbor_size', p.harbor_size, 'radius_km', p.radius_km),
    'geometry', json_build_object('type', 'Polygon', 'coordinates', json_build_array(g.ring))
)), '[]'::json))
FROM ports AS p JOIN rings AS g USING (port_id);
SQL
  mv "$OUT/$2.tmp" "$OUT/$2"
  echo "wrote $OUT/$2 ($(grep -o '"Feature"' "$OUT/$2" | wc -l) ports, $(wc -c <"$OUT/$2") bytes)"
}

generate geofence_radius_km port-geofences-gold.geojson
generate "$LIVE_RADIUS" port-geofences-live.geojson
