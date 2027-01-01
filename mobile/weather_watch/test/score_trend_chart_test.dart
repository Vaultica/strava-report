import 'package:fl_chart/fl_chart.dart';
import 'package:flutter_test/flutter_test.dart';
import 'package:material_ui/material_ui.dart';
import 'package:weather_watch/models.dart';
import 'package:weather_watch/widgets/score_trend_chart.dart';

ScoreTrendPoint _point(String ingestedAt, double score) => ScoreTrendPoint(
      ingestedAt: DateTime.parse(ingestedAt),
      overallScore: score,
      segmentCount: 2,
    );

ScoreTrend _trend({
  List<ScoreTrendPoint>? points,
  List<ScoreTrendExclusion>? exclusions,
  String coverageStatus = 'complete',
}) {
  return ScoreTrend(
    routeId: 'r1',
    startTime: DateTime.utc(2026, 12, 31, 9),
    asOf: DateTime.utc(2026, 12, 30, 21),
    speedMultiplier: 1,
    coverageStatus: coverageStatus,
    points: points ?? [],
    exclusions: exclusions ?? [],
  );
}

Future<void> _pumpChart(
  WidgetTester tester, {
  ScoreTrend? trend,
  bool isLoading = false,
  String? error,
}) {
  return tester.pumpWidget(
    MaterialApp(
      home: Scaffold(
        body: SingleChildScrollView(
          child: ScoreTrendChart(
            trend: trend,
            isLoading: isLoading,
            error: error,
          ),
        ),
      ),
    ),
  );
}

void main() {
  test('score trend model parses points and exclusions', () {
    final trend = ScoreTrend.fromJson({
      'route_id': 'r1',
      'start_time': '2026-12-31T09:00:00Z',
      'as_of': '2026-12-30T21:00:00Z',
      'speed_multiplier': 1.25,
      'coverage_status': 'partial',
      'points': [
        {
          'ingested_at': '2026-12-30T20:00:00Z',
          'overall_score': 6.5,
          'segment_count': 3,
        },
      ],
      'exclusions': [
        {
          'ingested_at': '2026-12-30T20:30:00Z',
          'reason': 'incomplete segment coverage',
        },
      ],
    });

    expect(trend.routeId, 'r1');
    expect(trend.speedMultiplier, 1.25);
    expect(trend.coverageStatus, 'partial');
    expect(trend.points.single.overallScore, 6.5);
    expect(trend.points.single.segmentCount, 3);
    expect(trend.exclusions.single.reason, 'incomplete segment coverage');
    expect(trend.asOf, DateTime.utc(2026, 12, 30, 21));
  });

  test('spots sort ingestion times and use elapsed hours', () {
    final spots = buildScoreTrendSpots([
      _point('2027-01-01T08:00:00Z', 8),
      _point('2026-12-30T20:00:00Z', 6),
      _point('2026-12-31T08:00:00Z', 7),
    ]);

    expect(spots.map((spot) => spot.x), [0, 12, 36]);
    expect(spots.map((spot) => spot.y), [6, 7, 8]);
  });

  testWidgets('loading and error states are visible', (tester) async {
    await _pumpChart(tester, isLoading: true);
    expect(find.byType(CircularProgressIndicator), findsOneWidget);
    expect(find.bySemanticsLabel('Loading forecast history'), findsOneWidget);

    await _pumpChart(tester, error: 'offline');
    expect(find.textContaining('Forecast history could not be loaded: offline'), findsOneWidget);
    expect(find.byType(CircularProgressIndicator), findsNothing);
  });

  testWidgets('empty and unavailable states do not render a chart', (tester) async {
    await _pumpChart(tester, trend: _trend(coverageStatus: 'empty'));
    expect(find.text('No forecast history is available for this ride.'), findsOneWidget);
    expect(find.byType(LineChart), findsNothing);

    await _pumpChart(tester, trend: _trend(coverageStatus: 'unavailable'));
    expect(
      find.text('Forecast history is unavailable for the current route coverage.'),
      findsOneWidget,
    );
    expect(find.byType(LineChart), findsNothing);
  });

  testWidgets('a single point renders a chart and timestamp', (tester) async {
    await _pumpChart(
      tester,
      trend: _trend(points: [_point('2026-12-30T20:00:00Z', 6)]),
    );

    expect(find.byType(LineChart), findsOneWidget);
    expect(find.textContaining('One forecast vintage'), findsOneWidget);
  });

  testWidgets('multiple points and exclusions render with semantics', (tester) async {
    await _pumpChart(
      tester,
      trend: _trend(
        coverageStatus: 'partial',
        points: [
          _point('2026-12-30T20:00:00Z', 6),
          _point('2026-12-30T21:00:00Z', 8),
        ],
        exclusions: [
          ScoreTrendExclusion(
            ingestedAt: DateTime.utc(2026, 12, 30, 20, 30),
            reason: 'incomplete segment coverage',
          ),
        ],
      ),
    );

    expect(find.byType(LineChart), findsOneWidget);
    expect(
      find.text('1 forecast vintage excluded (incomplete or incompatible)'),
      findsOneWidget,
    );
    expect(
      find.bySemanticsLabel(
        'RideCast score history, 2 forecast vintages, latest score 8.0 out of 10, 1 excluded',
      ),
      findsOneWidget,
    );
  });
}
