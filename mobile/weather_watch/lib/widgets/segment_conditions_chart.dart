import 'package:fl_chart/fl_chart.dart';
import 'package:material_ui/material_ui.dart';

import '../models.dart';

enum SegmentChartMetric { temperature, wind, rain }

extension SegmentChartMetricDetails on SegmentChartMetric {
  String get chipLabel => switch (this) {
        SegmentChartMetric.temperature => 'Temp',
        SegmentChartMetric.wind => 'Wind',
        SegmentChartMetric.rain => 'Rain',
      };

  String get label => switch (this) {
        SegmentChartMetric.temperature => 'Temperature',
        SegmentChartMetric.wind => 'Wind',
        SegmentChartMetric.rain => 'Rain probability',
      };

  String get unit => switch (this) {
        SegmentChartMetric.temperature => 'C',
        SegmentChartMetric.wind => 'km/h',
        SegmentChartMetric.rain => '%',
      };

  double? valueFor(SegmentScore segment) => switch (this) {
        SegmentChartMetric.temperature => segment.tempC,
        SegmentChartMetric.wind => segment.windKmh,
        SegmentChartMetric.rain => segment.precipProb?.toDouble(),
      };
}

List<FlSpot> buildSegmentChartSpots(
  List<SegmentScore> segments,
  SegmentChartMetric metric,
) {
  final sorted = List<SegmentScore>.of(segments)
    ..sort((a, b) => a.arrivalTime.compareTo(b.arrivalTime));
  if (sorted.isEmpty) return [];

  final start = sorted.first.arrivalTime;
  final spots = <FlSpot>[];
  for (final segment in sorted) {
    final value = metric.valueFor(segment);
    if (value == null) continue;
    final hours = segment.arrivalTime.difference(start).inSeconds / 3600;
    spots.add(FlSpot(hours, value));
  }
  return spots;
}

class SegmentConditionsChart extends StatefulWidget {
  final List<SegmentScore> segments;

  const SegmentConditionsChart({super.key, required this.segments});

  @override
  State<SegmentConditionsChart> createState() => _SegmentConditionsChartState();
}

class _SegmentConditionsChartState extends State<SegmentConditionsChart> {
  SegmentChartMetric _metric = SegmentChartMetric.temperature;

  @override
  Widget build(BuildContext context) {
    if (widget.segments.isEmpty) {
      return const Card(
        child: Padding(
          padding: EdgeInsets.all(16),
          child: Text('No segment conditions available'),
        ),
      );
    }

    final segments = List<SegmentScore>.of(widget.segments)
      ..sort((a, b) => a.arrivalTime.compareTo(b.arrivalTime));
    final start = segments.first.arrivalTime;
    final end = segments.last.arrivalTime;
    final timeRange = '${_formatTime(start)}-${_formatTime(end)}';
    final spots = buildSegmentChartSpots(segments, _metric);

    return Card(
      child: Padding(
        padding: const EdgeInsets.all(12),
        child: Column(
          crossAxisAlignment: CrossAxisAlignment.start,
          mainAxisSize: MainAxisSize.min,
          children: [
            const Text(
              'Conditions during ride',
              style: TextStyle(fontSize: 16, fontWeight: FontWeight.bold),
            ),
            const SizedBox(height: 12),
            Wrap(
              spacing: 8,
              runSpacing: 8,
              children: SegmentChartMetric.values.map((metric) {
                return FilterChip(
                  label: Text(metric.chipLabel),
                  selected: _metric == metric,
                  onSelected: (_) => setState(() => _metric = metric),
                );
              }).toList(),
            ),
            const SizedBox(height: 12),
            Text(
              '${_metric.label} (${_metric.unit}) | $timeRange',
              style: TextStyle(fontSize: 12, color: Colors.grey[700]),
            ),
            const SizedBox(height: 8),
            if (spots.isEmpty)
              SizedBox(
                height: 180,
                child: Center(
                  child: Text('No ${_metric.label.toLowerCase()} data'),
                ),
              )
            else
              Semantics(
                label: '${_metric.label} chart, $timeRange',
                child: SizedBox(
                  height: 200,
                  child: _buildChart(spots, start, end),
                ),
              ),
          ],
        ),
      ),
    );
  }

  Widget _buildChart(List<FlSpot> spots, DateTime start, DateTime end) {
    final values = spots.map((spot) => spot.y).toList();
    final minValue = values.reduce((a, b) => a < b ? a : b);
    final maxValue = values.reduce((a, b) => a > b ? a : b);
    final valueRange = maxValue - minValue;
    final padding = valueRange == 0 ? 1.0 : valueRange * 0.15;
    var minY = minValue - padding;
    final maxY = maxValue + padding;
    if (_metric != SegmentChartMetric.temperature && minY < 0 && maxY > 0) {
      minY = 0;
    }
    final yInterval = (maxY - minY) / 4;

    final hours = end.difference(start).inSeconds / 3600;
    final minX = hours > 0 ? 0.0 : -0.5;
    final maxX = hours > 0 ? hours : 0.5;
    final color = Theme.of(context).colorScheme.primary;

    return LineChart(
      LineChartData(
        minX: minX,
        maxX: maxX,
        minY: minY,
        maxY: maxY,
        gridData: const FlGridData(show: false),
        titlesData: FlTitlesData(
          leftTitles: AxisTitles(
            sideTitles: SideTitles(
              showTitles: true,
              reservedSize: 42,
              interval: yInterval,
              getTitlesWidget: (value, _) => Text(
                _formatY(value),
                style: const TextStyle(fontSize: 10),
              ),
            ),
          ),
          bottomTitles: AxisTitles(
            sideTitles: SideTitles(
              showTitles: hours > 0,
              reservedSize: 32,
              interval: hours > 0 ? hours / 4 : 1.0,
              getTitlesWidget: (value, _) => Text(
                _formatTime(start.add(Duration(seconds: (value * 3600).round()))),
                style: const TextStyle(fontSize: 10),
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
            isCurved: true,
            preventCurveOverShooting: true,
            color: color,
            barWidth: 2,
            dotData: const FlDotData(show: false),
            belowBarData: BarAreaData(
              show: true,
              color: color.withValues(alpha: 0.1),
            ),
          ),
        ],
      ),
    );
  }
}

String _formatTime(DateTime time) {
  final local = time.toLocal();
  final hour = local.hour.toString().padLeft(2, '0');
  final minute = local.minute.toString().padLeft(2, '0');
  return '$hour:$minute';
}

String _formatY(double value) {
  return value == value.roundToDouble()
      ? value.toInt().toString()
      : value.toStringAsFixed(1);
}
