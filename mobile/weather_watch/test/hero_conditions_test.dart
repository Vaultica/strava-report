import 'package:flutter_test/flutter_test.dart';
import 'package:weather_watch/models.dart';
import 'package:weather_watch/widgets/weather_hero_display.dart';

WeatherWindow _w({
  int? code,
  int? isDay,
  double? wind,
  double? gust,
  int? precipProb,
  List<String> flags = const [],
}) =>
    WeatherWindow(
      routeId: 'r1',
      day: '2026-12-31',
      slotStart: DateTime.utc(2026, 12, 31, 9),
      slotEnd: DateTime.utc(2026, 12, 31, 12),
      score: 5,
      weatherCode: code,
      isDay: isDay,
      windKmh: wind,
      gustKmh: gust,
      precipProb: precipProb,
      flags: flags,
    );

void main() {
  test('WMO code mapping covers the condition range', () {
    expect(heroConditionFor(_w(code: 0)), HeroCondition.clear);
    expect(heroConditionFor(_w(code: 1)), HeroCondition.partly);
    expect(heroConditionFor(_w(code: 2)), HeroCondition.partly);
    expect(heroConditionFor(_w(code: 3)), HeroCondition.overcast);
    expect(heroConditionFor(_w(code: 45)), HeroCondition.fog);
    expect(heroConditionFor(_w(code: 48)), HeroCondition.fog);
    expect(heroConditionFor(_w(code: 51)), HeroCondition.drizzle);
    expect(heroConditionFor(_w(code: 57)), HeroCondition.drizzle);
    expect(heroConditionFor(_w(code: 61)), HeroCondition.rain);
    expect(heroConditionFor(_w(code: 63)), HeroCondition.rain);
    expect(heroConditionFor(_w(code: 80)), HeroCondition.rain);
    expect(heroConditionFor(_w(code: 81)), HeroCondition.rain);
    expect(heroConditionFor(_w(code: 65)), HeroCondition.heavyRain);
    expect(heroConditionFor(_w(code: 67)), HeroCondition.heavyRain);
    expect(heroConditionFor(_w(code: 82)), HeroCondition.heavyRain);
    expect(heroConditionFor(_w(code: 71)), HeroCondition.snow);
    expect(heroConditionFor(_w(code: 77)), HeroCondition.snow);
    expect(heroConditionFor(_w(code: 85)), HeroCondition.snow);
    expect(heroConditionFor(_w(code: 86)), HeroCondition.snow);
    expect(heroConditionFor(_w(code: 95)), HeroCondition.thunderstorm);
    expect(heroConditionFor(_w(code: 99)), HeroCondition.thunderstorm);
  });

  test('wind overrides non-precipitation conditions only', () {
    expect(heroConditionFor(_w(code: 0, gust: 45)), HeroCondition.windy);
    expect(heroConditionFor(_w(code: 0, wind: 35)), HeroCondition.windy);
    expect(heroConditionFor(_w(code: 2, flags: ['Gusty'])), HeroCondition.windy);
    expect(heroConditionFor(_w(code: 3, gust: 50)), HeroCondition.windy);
    // Precipitation beats wind (old priority preserved)
    expect(heroConditionFor(_w(code: 61, gust: 45)), HeroCondition.rain);
    expect(heroConditionFor(_w(code: 95, gust: 45)), HeroCondition.thunderstorm);
    expect(heroConditionFor(_w(code: 71, gust: 45)), HeroCondition.snow);
    // Below thresholds: no override
    expect(heroConditionFor(_w(code: 0, wind: 20, gust: 25)), HeroCondition.clear);
  });

  test('null weather code falls back to legacy flag classifier', () {
    expect(heroConditionFor(_w(flags: ['Wet trail risk'])), HeroCondition.rain);
    expect(heroConditionFor(_w(precipProb: 60)), HeroCondition.rain);
    expect(heroConditionFor(_w(flags: ['Gusty'])), HeroCondition.windy);
    expect(heroConditionFor(_w(gust: 45)), HeroCondition.windy);
    expect(heroConditionFor(_w(flags: ['Cold'])), HeroCondition.clear);
    expect(heroConditionFor(_w()), HeroCondition.clear);
  });

  test('fromRideScore sets severity-max weather code and min is_day', () {
    final rs = RideScore(
      routeId: 'r1',
      startTime: DateTime.utc(2026, 12, 31, 9),
      totalDurationHours: 2,
      predictedSpeedKmh: 20,
      overallScore: 3.5,
      segments: [
        SegmentScore(
          segmentIndex: 0,
          arrivalTime: DateTime.utc(2026, 12, 31, 9),
          forecastTime: DateTime.utc(2026, 12, 31, 9),
          score: 3,
          weatherCode: 3,
          isDay: 1,
        ),
        SegmentScore(
          segmentIndex: 1,
          arrivalTime: DateTime.utc(2026, 12, 31, 10),
          forecastTime: DateTime.utc(2026, 12, 31, 10),
          score: 3,
          weatherCode: 61,
          isDay: 0,
        ),
      ],
    );
    final w = WeatherWindow.fromRideScore(rs);
    expect(w.weatherCode, 61); // rain (severity 4) beats overcast (1)
    expect(w.isDay, 0); // night if any segment is dark
    expect(heroConditionFor(w), HeroCondition.rain);
  });
}
