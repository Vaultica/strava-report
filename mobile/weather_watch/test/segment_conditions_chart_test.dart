import 'package:fl_chart/fl_chart.dart';
import 'package:flutter_test/flutter_test.dart';
import 'package:material_ui/material_ui.dart';
import 'package:weather_watch/models.dart';
import 'package:weather_watch/widgets/segment_conditions_chart.dart';

SegmentScore _seg(
  int index,
  int minutes, {
  double? temp,
  double? wind,
  int? rain,
}) {
  final arrival = DateTime.utc(2026, 12, 31, 9).add(Duration(minutes: minutes));
  return SegmentScore(
    segmentIndex: index,
    arrivalTime: arrival,
    forecastTime: arrival,
    score: 5,
    tempC: temp,
    windKmh: wind,
    precipProb: rain,
  );
}

Future<void> _pumpChart(WidgetTester tester, List<SegmentScore> segments) {
  return tester.pumpWidget(
    MaterialApp(
      home: Scaffold(
        body: SingleChildScrollView(
          child: SegmentConditionsChart(segments: segments),
        ),
      ),
    ),
  );
}

void main() {
  test('spots use elapsed hours, sort arrivals, and omit null values', () {
    final spots = buildSegmentChartSpots(
      [
        _seg(2, 90, temp: 14),
        _seg(0, 0, temp: 10),
        _seg(1, 30),
      ],
      SegmentChartMetric.temperature,
    );

    expect(spots, hasLength(2));
    expect(spots[0].x, 0);
    expect(spots[0].y, 10);
    expect(spots[1].x, 1.5);
    expect(spots[1].y, 14);
  });

  test('spots select wind and rain values independently', () {
    final segments = [
      _seg(0, 0, wind: 12, rain: 20),
      _seg(1, 60, wind: 18, rain: 80),
    ];

    final wind = buildSegmentChartSpots(segments, SegmentChartMetric.wind);
    final rain = buildSegmentChartSpots(segments, SegmentChartMetric.rain);

    expect(wind.map((spot) => spot.y), [12, 18]);
    expect(rain.map((spot) => spot.y), [20, 80]);
    expect(rain[1].x, 1);
  });

  testWidgets('metric chips switch the displayed chart', (tester) async {
    await _pumpChart(tester, [
      _seg(0, 0, temp: 10, wind: 12, rain: 20),
      _seg(1, 60, temp: 14, wind: 18, rain: 80),
    ]);

    expect(find.textContaining('Temperature (C)'), findsOneWidget);
    expect(find.byType(LineChart), findsOneWidget);

    await tester.tap(find.text('Wind'));
    await tester.pump();
    expect(find.textContaining('Wind (km/h)'), findsOneWidget);

    await tester.tap(find.text('Rain'));
    await tester.pump();
    expect(find.textContaining('Rain probability (%)'), findsOneWidget);
  });

  testWidgets('missing, empty, and single-point data are handled', (tester) async {
    await _pumpChart(tester, [
      _seg(0, 0, wind: 12),
      _seg(1, 60, wind: 18),
    ]);

    expect(find.text('No temperature data'), findsOneWidget);
    expect(find.byType(LineChart), findsNothing);

    await tester.tap(find.text('Wind'));
    await tester.pump();
    expect(find.byType(LineChart), findsOneWidget);

    await tester.tap(find.text('Rain'));
    await tester.pump();
    expect(find.text('No rain probability data'), findsOneWidget);

    await _pumpChart(tester, [_seg(0, 0, temp: 10, wind: 12, rain: 20)]);
    expect(find.byType(LineChart), findsOneWidget);

    await _pumpChart(tester, []);
    expect(find.text('No segment conditions available'), findsOneWidget);
    expect(find.byType(FilterChip), findsNothing);
  });
}
