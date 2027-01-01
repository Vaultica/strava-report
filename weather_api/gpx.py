"""GPX 1.1 export of the stored route, not the downsampled map preview."""

import json
import math
import re
from xml.etree import ElementTree as ET


def build_gpx(row: dict) -> bytes:
    coords = json.loads(row.get('coords_json') or '[]')
    if not isinstance(coords, list) or len(coords) < 2:
        raise ValueError('Not enough track points')
    try:
        elevations = json.loads(row.get('elevations_json') or '[]')
    except json.JSONDecodeError:
        elevations = []  # Optional elevation must not block an otherwise valid track.
    # The pipeline stores elevation only at these indexes (see elevation.py).
    step = max(1, len(coords) // 150)

    root = ET.Element('gpx', version='1.1', creator='RideCast',
                      xmlns='http://www.topografix.com/GPX/1/1')
    track = ET.SubElement(root, 'trk')
    name = re.sub(r'[\x00-\x08\x0b\x0c\x0e-\x1f\ud800-\udfff\ufffe\uffff]', '', row.get('name') or '')
    ET.SubElement(track, 'name').text = name or 'Route'
    segment = ET.SubElement(track, 'trkseg')
    for i, point in enumerate(coords):
        if not isinstance(point, list) or len(point) < 2:
            raise ValueError('Invalid track point')
        lat, lon = point[:2]
        if not (type(lat) in (float, int) and -90 <= lat <= 90
                and type(lon) in (float, int) and -180 <= lon <= 180):
            raise ValueError('Invalid coordinates')
        # GPX longitude is [-180, 180); use the equivalent meridian after rounding.
        if round(lon, 6) == 180:
            lon = -180
        pt = ET.SubElement(segment, 'trkpt', lat=f'{lat:.6f}', lon=f'{lon:.6f}')
        if isinstance(elevations, list) and i % step == 0 and i // step < len(elevations):
            elevation = elevations[i // step]
            if type(elevation) in (float, int) and math.isfinite(elevation):
                ET.SubElement(pt, 'ele').text = f'{elevation:.2f}'

    return ET.tostring(root, encoding='utf-8', xml_declaration=True)
