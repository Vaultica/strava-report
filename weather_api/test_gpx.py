"""Offline export checks. Run from weather_api: python -m unittest test_gpx."""

import json
import unittest
from unittest.mock import patch
from xml.etree import ElementTree as ET

from fastapi import HTTPException

import db
from main import route_gpx

NS = {'g': 'http://www.topografix.com/GPX/1/1'}


class RouteGpxTest(unittest.TestCase):
    def setUp(self):
        client = patch('db.get_client')
        self.addCleanup(client.stop)
        self.query = client.start().return_value.query
        self.rows = self.query.return_value.result
        self.row = {'name': 'Café & <hill>', 'coords_json': '[[1, 2], [3, 4]]'}
        self.rows.return_value = [self.row]

    def test_full_track_and_sparse_elevations(self):
        self.row.update(
            coords_json=json.dumps([[51, i / 1000000] for i in range(302)]),
            elevations_json=json.dumps([10, 12.5, None]),
        )
        response = route_gpx('strava:123')
        self.assertEqual(response.media_type, 'application/gpx+xml')
        self.assertEqual(response.headers['cache-control'], 'no-store')
        root = ET.fromstring(response.body)
        self.assertEqual(root.attrib['version'], '1.1')
        self.assertEqual(root.findtext('g:trk/g:name', namespaces=NS), self.row['name'])
        points = root.findall('g:trk/g:trkseg/g:trkpt', NS)
        self.assertEqual(len(points), 302)
        self.assertEqual(points[-1].attrib, {'lat': '51.000000', 'lon': '0.000301'})
        self.assertEqual(points[1].get('lon'), '0.000001')
        self.assertEqual([i for i, p in enumerate(points) if p.find('g:ele', NS) is not None], [0, 2])
        self.assertEqual(float(points[2].findtext('g:ele', namespaces=NS)), 12.5)

        # The existing detail endpoint still returns the sampled preview.
        preview = db.get_route_detail('strava:123')
        self.assertEqual(len(preview['points']), 3)
        self.assertEqual(preview['points'][1]['lon'], 0.000002)

    def test_no_elevation_and_bound_route_id(self):
        route_id = "komoot:O'Brien"
        data = route_gpx(route_id).body
        self.assertEqual(len(ET.fromstring(data).findall('.//g:trkpt', NS)), 2)
        self.assertNotIn(b'<ele>', data)
        sql = self.query.call_args.args[0]
        self.assertNotIn(route_id, sql)
        self.assertIn('@route_id', sql)
        params = self.query.call_args.kwargs['job_config'].query_parameters
        self.assertEqual(params[0].value, route_id)

    def test_dateline_and_unreadable_optional_elevations(self):
        self.row.update(coords_json='[[1, 180], [2, 179.9999999]]', elevations_json='bad')
        track = ET.fromstring(route_gpx('r1').body)
        points = track.findall('.//g:trkpt', NS)
        self.assertEqual([float(p.get('lon')) for p in points], [-180, -180])
        self.assertIsNone(track.find('.//g:ele', NS))

    def test_no_partial_or_empty_export(self):
        for coords in [None, 'bad', '[]', '[[1, 2]]', '[[1, 2], [91, 3], [4, 5]]']:
            with self.subTest(coords=coords), self.assertRaises(HTTPException) as error:
                self.row['coords_json'] = coords
                route_gpx('r1')
            self.assertEqual(error.exception.status_code, 422)

    def test_unknown_route(self):
        self.rows.return_value = []
        with self.assertRaises(HTTPException) as error:
            route_gpx('missing')
        self.assertEqual(error.exception.status_code, 404)
