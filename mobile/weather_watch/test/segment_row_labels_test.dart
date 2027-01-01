import 'package:flutter_test/flutter_test.dart';
import 'package:weather_watch/models.dart';
import 'package:weather_watch/screens/route_detail_screen.dart';

SegmentScore _seg({int? prob, double? mm, double? wind, double? gust}) => SegmentScore(
      segmentIndex: 0,
      arrivalTime: DateTime.utc(2027, 1, 1, 9),
      forecastTime: DateTime.utc(2027, 1, 1, 9),
      score: 5,
      precipProb: prob,
      precipMm: mm,
      windKmh: wind,
      gustKmh: gust,
    );

void main() {
  test('rain label combines probability and volume (#122)', () {
    expect(formatRainLabel(_seg(prob: 80, mm: 2.5)), '80% · 2.5mm');
    expect(formatRainLabel(_seg(prob: 80)), '80%');
    expect(formatRainLabel(_seg(mm: 2.5)), '2.5mm');
    expect(formatRainLabel(_seg(mm: 0.04)), '<0.1mm');
    expect(formatRainLabel(_seg()), '');
    expect(formatRainLabel(_seg(prob: 0, mm: 0)), '');
  });

  test('wind label adds gusts only when stronger than average wind (#122)', () {
    expect(formatWindLabel(_seg(wind: 25, gust: 40)), '25 km/h gusting 40');
    expect(formatWindLabel(_seg(wind: 25)), '25 km/h');
    expect(formatWindLabel(_seg(wind: 25, gust: 20)), '25 km/h');
    expect(formatWindLabel(_seg()), '');
  });
}
