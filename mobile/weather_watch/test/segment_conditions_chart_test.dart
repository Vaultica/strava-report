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
  double? gust,
  int? rain,
  double? rainMm,
}) {
  final arrival = DateTime.utc(2026, 12, 31, 9).add(Duration(minutes: minutes));
  return SegmentScore(
    segmentIndex: index,
    arrivalTime: arrival,
    forecastTime: arrival,
    score: 5,
    tempC: temp,
    windKmh: wind,
    gustKmh: gust,
    precipProb: rain,
    precipMm: rainMm,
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

  test('secondary spots select gusts and rain volume (#122)', () {
    final segments = [
      _seg(0, 0, wind: 12, gust: 20, rain: 20, rainMm: 0.5),
      _seg(1, 60, wind: 18, gust: 30, rain: 80, rainMm: 2.5),
      _seg(2, 120, wind: 10, rain: 10), // no gust/mm — omitted from secondary
    ];

    final gusts = buildSegmentChartSpots(segments, SegmentChartMetric.wind, secondary: true);
    final mm = buildSegmentChartSpots(segments, SegmentChartMetric.rain, secondary: true);
    final tempSecondary = buildSegmentChartSpots(segments, SegmentChartMetric.temperature, secondary: true);

    expect(gusts.map((spot) => spot.y), [20, 30]);
    expect(mm.map((spot) => spot.y), [0.5, 2.5]);
    expect(mm[1].x, 1);
    expect(tempSecondary, isEmpty);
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

  testWidgets('wind chip draws gusts as a second dashed line (#122)', (tester) async {
    await _pumpChart(tester, [
      _seg(0, 0, wind: 12, gust: 20),
      _seg(1, 60, wind: 18, gust: 30),
    ]);

    await tester.tap(find.text('Wind'));
    await tester.pump();

    expect(find.textContaining('Wind (km/h) · Gusts (km/h)'), findsOneWidget);
    final chart = tester.widget<LineChart>(find.byType(LineChart));
    expect(chart.data.lineBarsData, hasLength(2));
    expect(chart.data.lineBarsData[1].dashArray, isNotNull);
    // Y range covers both series
    expect(chart.data.maxY, greaterThanOrEqualTo(30));
  });

  testWidgets('rain chip overlays a dual-axis chart for volume (#122)', (tester) async {
    await _pumpChart(tester, [
      _seg(0, 0, rain: 20, rainMm: 0.5),
      _seg(1, 60, rain: 80, rainMm: 2.5),
    ]);

    await tester.tap(find.text('Rain'));
    await tester.pump();

    expect(find.textContaining('Rain probability (%) · Rain volume (mm)'), findsOneWidget);
    // Two overlaid LineCharts: probability (left axis) + volume (right axis)
    expect(find.byType(LineChart), findsNWidgets(2));
    final charts = tester.widgetList<LineChart>(find.byType(LineChart)).toList();
    expect(charts[0].data.lineBarsData, hasLength(1));
    expect(charts[1].data.lineBarsData, hasLength(1));
    // Each chart keeps its own Y scale
    expect(charts[0].data.maxY, greaterThanOrEqualTo(80));
    expect(charts[1].data.maxY, lessThan(80));
    // Secondary reserves the same bottom title space (blank widgets) so the
    // two overlaid plot areas align vertically
    expect(charts[1].data.titlesData.bottomTitles.sideTitles.showTitles, isTrue);
  });

  testWidgets('rain without volume data keeps the single-axis chart', (tester) async {
    await _pumpChart(tester, [
      _seg(0, 0, rain: 20),
      _seg(1, 60, rain: 80),
    ]);

    await tester.tap(find.text('Rain'));
    await tester.pump();

    expect(find.textContaining('Rain probability (%) |'), findsOneWidget);
    expect(find.byType(LineChart), findsOneWidget);
    expect(find.text('Rain volume (mm)'), findsNothing);
  });

  testWidgets('legend maps line styles to metrics when secondary data exists', (tester) async {
    await _pumpChart(tester, [
      _seg(0, 0, wind: 12, gust: 20, rain: 20, rainMm: 0.5),
      _seg(1, 60, wind: 18, gust: 30, rain: 80, rainMm: 2.5),
    ]);

    await tester.tap(find.text('Wind'));
    await tester.pump();
    expect(find.text('Wind (km/h)'), findsOneWidget);
    expect(find.text('Gusts (km/h)'), findsOneWidget);

    await tester.tap(find.text('Rain'));
    await tester.pump();
    expect(find.text('Rain probability (%)'), findsOneWidget);
    expect(find.text('Rain volume (mm)'), findsOneWidget);
  });
}
