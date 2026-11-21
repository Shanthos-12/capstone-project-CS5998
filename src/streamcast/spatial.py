"""Fixed official-geometry neighbours and strictly H-1 observations."""

from datetime import datetime
import json

from streamcast.ingestion import sha256


def build_adjacency(path, zones, source_url):
    from shapely.geometry import shape
    from shapely import make_valid
    from shapely.ops import unary_union

    acquisition = path.with_suffix(path.suffix + ".acquired-at.txt")
    acquired_at = acquisition.read_text().strip()
    parsed = datetime.fromisoformat(acquired_at.replace("Z", "+00:00"))
    if parsed.tzinfo is None:
        raise ValueError("Boundary acquisition timestamp must include a UTC offset")
    document = json.loads(path.read_text())
    if document.get("type") != "FeatureCollection":
        raise ValueError("Official boundaries must be a GeoJSON FeatureCollection")
    parts, identities, repaired = {}, {}, []
    for feature in document["features"]:
        properties = {k.lower(): v for k, v in feature["properties"].items()}
        zone = int(properties["locationid"])
        identity = (properties.get("zone"), properties.get("borough"))
        if zone in identities and identities[zone] != identity:
            raise ValueError("Conflicting boundary identities for one LocationID")
        identities[zone] = identity
        geometry = shape(feature["geometry"])
        if not geometry.is_valid:
            geometry = make_valid(geometry)
            repaired.append(zone)
        if geometry.is_empty or not geometry.is_valid or geometry.geom_type not in {"Polygon", "MultiPolygon"}:
            raise ValueError(f"Unusable boundary geometry for zone {zone}")
        parts.setdefault(zone, []).append(geometry)
    # Official sources may represent a zone using several island/polygon records.
    # Dissolve by stable geographic identity, not by learned demand or performance.
    geometries = {z: unary_union(gs) for z, gs in parts.items()}
    for zone, geometry in geometries.items():
        if geometry.is_empty or not geometry.is_valid or geometry.geom_type not in {"Polygon", "MultiPolygon"}:
            raise ValueError(f"Unusable dissolved boundary for zone {zone}")
    if not set(zones).issubset(geometries):
        raise ValueError("Boundary file omits selected zones")
    neighbours = {str(z): sorted(other for other in zones if other != z and geometries[z].touches(geometries[other])) for z in zones}
    return {"neighbours": neighbours, "rule": "queen_contiguity_exact_touches_including_point_contacts",
            "scope": "selected_modelled_zones_only", "geometry_repaired_with_make_valid": repaired,
            "geometry_count": len(geometries), "source_feature_count": len(document["features"]),
            "multipart_zone_rows_dissolved": {str(z): len(gs) for z, gs in parts.items() if len(gs)>1},
            "dissolve_rule": "unary_union by LocationID after checking matching zone name and borough",
            "source_url": source_url, "acquired_at_utc": acquired_at,
            "source_size_bytes": path.stat().st_size, "source_sha256": sha256(path),
            "isolated_zones": [int(z) for z, ns in neighbours.items() if not ns],
            "isolate_policy": "sum=mean=0 structurally; neighbour_count=0; missing neighbour history remains null"}


def add_spatial_view(con, adjacency):
    """Requires temporal and observations views; produces spatial_features."""
    mapping = adjacency["neighbours"]
    ids = set(int(z) for z in mapping)
    if any(int(z) in ns or len(ns) != len(set(ns)) or not set(ns).issubset(ids) for z, ns in mapping.items()):
        raise ValueError("Invalid adjacency IDs, self edges or duplicate edges")
    if any(int(z) not in mapping[str(n)] for z, ns in mapping.items() for n in ns):
        raise ValueError("Adjacency must be symmetric")
    con.execute("CREATE OR REPLACE TEMP TABLE edges(zone_id INTEGER, neighbour_id INTEGER)")
    edges = [(int(z), n) for z, ns in mapping.items() for n in ns]
    if edges:
        con.executemany("INSERT INTO edges VALUES (?,?)", edges)
    con.sql("""SELECT t.*,s.neighbour_count,s.neighbour_sum_1h,s.neighbour_mean_1h
        FROM temporal t JOIN (
          SELECT t.zone_id,t.hour_start,COUNT(e.neighbour_id)::INTEGER AS neighbour_count,
            CASE WHEN COUNT(e.neighbour_id)=0 THEN 0
                 WHEN COUNT(o.pickup_count)=COUNT(e.neighbour_id) THEN SUM(o.pickup_count) END AS neighbour_sum_1h,
            CASE WHEN COUNT(e.neighbour_id)=0 THEN 0
                 WHEN COUNT(o.pickup_count)=COUNT(e.neighbour_id) THEN AVG(o.pickup_count) END AS neighbour_mean_1h
          FROM temporal t LEFT JOIN edges e ON e.zone_id=t.zone_id
          LEFT JOIN observations o ON o.zone_id=e.neighbour_id AND o.pickup_hour_utc=t.hour_start-INTERVAL '1 hour'
          GROUP BY t.zone_id,t.hour_start
        ) s USING(zone_id,hour_start)""").create_view("spatial_features", replace=True)
