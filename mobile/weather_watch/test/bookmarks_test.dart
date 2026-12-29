import 'package:flutter_test/flutter_test.dart';
import 'package:weather_watch/models.dart';
import 'package:weather_watch/screens/home_screen.dart';

WeatherWindow _w(String id, double score) => WeatherWindow(
      routeId: id,
      day: '2026-12-31',
      slotStart: DateTime.utc(2026, 12, 31, 9),
      slotEnd: DateTime.utc(2026, 12, 31, 12),
      score: score,
    );

SegmentScore _seg(int i, {double? temp, int? precip, double? wind, int? code}) =>
    SegmentScore(
      segmentIndex: i,
      arrivalTime: DateTime.utc(2026, 12, 31, 9 + i),
      forecastTime: DateTime.utc(2026, 12, 31, 9 + i),
      score: 3.0,
      tempC: temp,
      precipProb: precip,
      windKmh: wind,
      weatherCode: code,
    );

void main() {
  test('composeHeroWindows: pinned first, duplicates excluded, fills to max', () {
    final filtered = [_w('a', 5), _w('b', 4), _w('c', 3), _w('d', 2)];
    final pinned = [_w('b', 1.5)];
    final result = composeHeroWindows(filtered, pinned);
    expect(result.map((w) => w.routeId).toList(), ['b', 'a', 'c']);
    expect(result.first.score, 1.5); // pinned window kept as-is
  });

  test('composeHeroWindows: more pinned than max truncates', () {
    final pinned = [_w('p1', 1), _w('p2', 1), _w('p3', 1), _w('p4', 1)];
    final result = composeHeroWindows([_w('a', 5)], pinned);
    expect(result.map((w) => w.routeId).toList(), ['p1', 'p2', 'p3']);
  });

  test('composeHeroWindows: no pinned behaves like top-score sort', () {
    final result = composeHeroWindows([_w('a', 2), _w('b', 5), _w('c', 3)], []);
    expect(result.map((w) => w.routeId).toList(), ['b', 'c', 'a']);
  });

  test('fromRideScore aggregates segments: max precip/wind, mean temp, rain flag', () {
    final rs = RideScore(
      routeId: 'r1',
      startTime: DateTime.utc(2026, 12, 31, 9),
      totalDurationHours: 2,
      predictedSpeedKmh: 20,
      overallScore: 3.5,
      segments: [
        _seg(0, temp: 10, precip: 20, wind: 15, code: 3),
        _seg(1, temp: 14, precip: 60, wind: 35, code: 61),
      ],
    );
    final w = WeatherWindow.fromRideScore(rs, routeName: 'Test route');
    expect(w.routeId, 'r1');
    expect(w.routeName, 'Test route');
    expect(w.score, 3.5);
    expect(w.precipProb, 60);
    expect(w.windKmh, 35);
    expect(w.tempC, 12);
    expect(w.flags, ['rain']);
    expect(w.day, '2026-12-31');
    expect(w.slotEnd, DateTime.utc(2026, 12, 31, 11));
  });

  test('fromRideScore: snow flag wins over rain; empty segments give nulls', () {
    final snowy = RideScore(
      routeId: 'r2',
      startTime: DateTime.utc(2026, 12, 31, 9),
      totalDurationHours: 1,
      predictedSpeedKmh: 20,
      overallScore: 1.0,
      segments: [_seg(0, code: 61), _seg(1, code: 71)],
    );
    expect(WeatherWindow.fromRideScore(snowy).flags, ['snow']);

    final empty = RideScore(
      routeId: 'r3',
      startTime: DateTime.utc(2026, 12, 31, 9),
      totalDurationHours: 1,
      predictedSpeedKmh: 20,
      overallScore: 2.0,
      segments: [],
    );
    final w = WeatherWindow.fromRideScore(empty);
    expect(w.tempC, isNull);
    expect(w.precipProb, isNull);
    expect(w.flags, isEmpty);
  });

  test('Bookmark JSON roundtrip', () {
    final b = Bookmark(routeId: 'r1', preferredStart: DateTime(2026, 12, 31, 9, 30));
    final decoded = Bookmark.fromJson(b.toJson());
    expect(decoded.routeId, 'r1');
    expect(decoded.preferredStart, DateTime(2026, 12, 31, 9, 30));
  });

  test('bookmarkLabel formats', () {
    expect(bookmarkLabel(DateTime(2026, 12, 31, 9)), 'Thu 9am');
    expect(bookmarkLabel(DateTime(2026, 12, 31, 9, 30)), 'Thu 9:30am');
    expect(bookmarkLabel(DateTime(2026, 12, 31, 13)), 'Thu 1pm');
    expect(bookmarkLabel(DateTime(2026, 12, 31, 0)), 'Thu 12am');
  });
}
