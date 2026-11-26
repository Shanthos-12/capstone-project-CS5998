"""Local-only map geometry for the dashboard; prediction never depends on this view."""
import json
import logging
from pathlib import Path

from streamcast.config import load_config
from streamcast.ingestion import sha256
from streamcast.prediction import PredictionError, signature


def load_boundaries(config_path, predictor):
    """Validate the configured source and dissolve parts by stable zone ID."""
    from shapely.geometry import shape, mapping
    from shapely.ops import unary_union

    try:
        config_path = Path(config_path)
        config = load_config(config_path)
        path = (config_path.resolve().parent / config['modelling']['boundary_file']).resolve()
        before = signature(path)
        digest = sha256(path)
        adjacency = predictor.bundle.adjacency
        if adjacency and digest != adjacency['source_sha256']:
            raise ValueError('Boundary source differs from frozen adjacency')
        source = json.loads(path.read_text())
        if source['type'] != 'FeatureCollection':
            raise ValueError('Expected FeatureCollection')
        parts, identities = {}, {}
        for feature in source['features']:
            props = {k.lower(): v for k, v in feature['properties'].items()}
            zone = int(props['locationid'])
            if zone not in predictor.zones:
                continue
            identity = (props['zone'], props['borough'])
            if zone in identities and identity != identities[zone]:
                raise ValueError('Conflicting zone identities')
            if props['zone'] != predictor.history.zone_names[zone]:
                raise ValueError('Boundary name differs from model zone')
            identities[zone] = identity
            geometry = shape(feature['geometry'])
            if geometry.is_empty or not geometry.is_valid or geometry.geom_type not in {'Polygon', 'MultiPolygon'}:
                raise ValueError('Invalid polygon')
            xmin, ymin, xmax, ymax = geometry.bounds
            if not (-180 <= xmin <= xmax <= 180 and -85 <= ymin <= ymax <= 85):
                raise ValueError('Expected longitude/latitude coordinates')
            parts.setdefault(zone, []).append(geometry)
        if set(parts) != set(predictor.zones):
            raise ValueError('Missing supported zones')
        features = []
        for zone in sorted(parts):
            geometry = unary_union(parts[zone])
            if not geometry.is_valid or geometry.is_empty:
                raise ValueError('Invalid dissolved polygon')
            features.append({'type': 'Feature', 'properties': {
                'zone_id': zone, 'zone_name': predictor.history.zone_names[zone]},
                'geometry': mapping(geometry)})
        if signature(path) != before:
            raise ValueError('Boundary source changed during reading')
        return {'type': 'FeatureCollection', 'features': features,
                'source_url': config['modelling']['boundary_url'], 'source_sha256': digest}, path, before
    except (OSError, ValueError, KeyError, TypeError, ImportError) as exc:
        logging.getLogger(__name__).exception('Dashboard boundaries unavailable')
        raise PredictionError('boundaries_unavailable', 'Local zone boundaries are missing or incompatible. Forecast tables remain available.') from exc
