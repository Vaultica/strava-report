import 'package:fl_chart/fl_chart.dart';
import 'package:material_ui/material_ui.dart';

import '../models.dart';

List<FlSpot> buildScoreTrendSpots(List<ScoreTrendPoint> points) {
  final sorted = List<ScoreTrendPoint>.of(points)
    ..sort((a, b) => a.ingestedAt.compareTo(b.ingestedAt));
  if (sorted.isEmpty) return [];
  final start = sorted.first.ingestedAt;
  return sorted.map((point) {
    final hours = point.ingestedAt.difference(start).inSeconds / 3600;
    return FlSpot(hours, point.overallScore);
  }).toList();
}

class ScoreTrendChart extends StatelessWidget {
  final ScoreTrend? trend;
  final bool isLoading;
  final String? error;

  const ScoreTrendChart({
    super.key,
    required this.trend,
    this.isLoading = false,
    this.error,
  });

  @override
  Widget build(BuildContext context) {
    final trend = this.trend;
    return Card(
      child: Padding(
        padding: const EdgeInsets.all(16),
        child: Column(
          crossAxisAlignment: CrossAxisAlignment.start,
          mainAxisSize: MainAxisSize.min,
          children: [
            const Text(
              'RideCast forecast history',
              style: TextStyle(fontSize: 16, fontWeight: FontWeight.bold),
            ),
            const SizedBox(height: 4),
            Text(
              'Overall score by forecast ingestion time',
              style: TextStyle(fontSize: 12, color: Colors.grey[700]),
            ),
            const SizedBox(height: 12),
            if (isLoading)
              const Semantics(
                label: 'Loading forecast history',
                child: Center(
                  child: Padding(
                    padding: EdgeInsets.all(16),
                    child: CircularProgressIndicator(),
                  ),
                ),
              )
            else if (error != null)
              Semantics(
                liveRegion: true,
                label: 'Forecast history error',
                child: Text(
                  'Forecast history could not be loaded: $error',
                  style: TextStyle(color: Colors.red[700]),
                ),
              )
            else if (trend == null)
              const Text('No forecast history loaded')
            else ...[
              _buildTrend(context, trend),
            ],
          ],
        ),
      ),
    );
  }

  Widget _buildTrend(BuildContext context, ScoreTrend trend) {
    final spots = buildScoreTrendSpots(trend.points);
    final exclusionCount = trend.exclusions.length;
    return Column(
      crossAxisAlignment: CrossAxisAlignment.start,
      mainAxisSize: MainAxisSize.min,
      children: [
        if (spots.isEmpty)
          Padding(
            padding: const EdgeInsets.symmetric(vertical: 16),
            child: Text(_emptyMessage(trend.coverageStatus)),
          )
        else ...[
          if (spots.length == 1)
            Padding(
              padding: const EdgeInsets.only(bottom: 8),
              child: Text(
                'One forecast vintage · ${_formatTimestamp(trend.points.first.ingestedAt)}',
                style: TextStyle(fontSize: 12, color: Colors.grey[700]),
              ),
            ),
          Semantics(
            label: _semanticsLabel(trend),
            child: SizedBox(
              height: 200,
              child: _buildChart(spots, trend.points),
            ),
          ),
        ],
        if (exclusionCount > 0) ...[
          const SizedBox(height: 8),
          Text(
            '$exclusionCount forecast ${exclusionCount == 1 ? 'vintage' : 'vintages'} '
            'excluded (incomplete or incompatible)',
            style: TextStyle(fontSize: 12, color: Colors.grey[700]),
          ),
        ],
      ],
    );
  }

  Widget _buildChart(List<FlSpot> spots, List<ScoreTrendPoint> points) {
    final sorted = List<ScoreTrendPoint>.of(points)
      ..sort((a, b) => a.ingestedAt.compareTo(b.ingestedAt));
    final start = sorted.first.ingestedAt;
    final hours = sorted.last.ingestedAt.difference(start).inSeconds / 3600;
    final hasTimeRange = hours > 0;
    final color = Theme.of(context).colorScheme.primary;
    return LineChart(
      LineChartData(
        minX: hasTimeRange ? 0.0 : -0.5,
        maxX: hasTimeRange ? hours : 0.5,
        minY: 0.0,
        maxY: 10.0,
        gridData: const FlGridData(show: true),
        titlesData: FlTitlesData(
          leftTitles: AxisTitles(
            sideTitles: SideTitles(
              showTitles: true,
              reservedSize: 32,
              interval: 2.0,
              getTitlesWidget: (value, _) => Text(
                value.toInt().toString(),
                style: const TextStyle(fontSize: 10),
              ),
            ),
          ),
          bottomTitles: AxisTitles(
            sideTitles: SideTitles(
              showTitles: hasTimeRange,
              reservedSize: 36,
              interval: hasTimeRange ? hours / 4 : 1.0,
              getTitlesWidget: (value, _) => Text(
                _formatTimestamp(
                  start.add(Duration(seconds: (value * 3600).round())),
                ),
                style: const TextStyle(fontSize: 9),
              ),
            ),
          ),
          topTitles: const AxisTitles(sideTitles: SideTitles(showTitles: false)),
          rightTitles: const AxisTitles(sideTitles: SideTitles(showTitles: false)),
        ),
        borderData: FlBorderData(show: false),
        lineBarsData: [
          LineChartBarData(
            spots: spots,
            color: color,
            barWidth: 2,
            dotData: const FlDotData(show: true),
            belowBarData: BarAreaData(
              show: true,
              color: color.withValues(alpha: 0.1),
            ),
          ),
        ],
      ),
    );
  }

  String _emptyMessage(String coverageStatus) {
    switch (coverageStatus) {
      case 'unavailable':
        return 'Forecast history is unavailable for the current route coverage.';
      case 'partial':
        return 'No complete forecast vintages are available.';
      default:
        return 'No forecast history is available for this ride.';
    }
  }

  String _semanticsLabel(ScoreTrend trend) {
    final latest = trend.points
        .reduce((a, b) => a.ingestedAt.isAfter(b.ingestedAt) ? a : b);
    final exclusions = trend.exclusions.length;
    return 'RideCast score history, ${trend.points.length} forecast '
        '${trend.points.length == 1 ? 'vintage' : 'vintages'}, latest score '
        '${latest.overallScore.toStringAsFixed(1)} out of 10, '
        '$exclusions excluded';
  }
}

String _formatTimestamp(DateTime time) {
  final local = time.toLocal();
  final month = local.month.toString().padLeft(2, '0');
  final day = local.day.toString().padLeft(2, '0');
  final hour = local.hour.toString().padLeft(2, '0');
  final minute = local.minute.toString().padLeft(2, '0');
  return '$month-$day $hour:$minute';
}
