import 'package:fl_chart/fl_chart.dart';
import 'package:material_ui/material_ui.dart';

import '../models.dart';

enum SegmentChartMetric { temperature, wind, rain }

/// Chart layout role (#122): single-axis chart, or one half of the
/// dual-axis rain overlay (primary = left labels, secondary = right labels).
enum _AxisRole { single, dualPrimary, dualSecondary }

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

  /// Second series per metric (#122): gusts for wind, rain volume for rain.
  double? secondaryValueFor(SegmentScore segment) => switch (this) {
        SegmentChartMetric.temperature => null,
        SegmentChartMetric.wind => segment.gustKmh,
        SegmentChartMetric.rain => segment.precipMm,
      };

  String get secondaryLabel => switch (this) {
        SegmentChartMetric.temperature => '',
        SegmentChartMetric.wind => 'Gusts',
        SegmentChartMetric.rain => 'Rain volume',
      };

  String get secondaryUnit => switch (this) {
        SegmentChartMetric.temperature => '',
        SegmentChartMetric.wind => 'km/h',
        SegmentChartMetric.rain => 'mm',
      };
}

List<FlSpot> buildSegmentChartSpots(
  List<SegmentScore> segments,
  SegmentChartMetric metric, {
  bool secondary = false,
}) {
  final sorted = List<SegmentScore>.of(segments)
    ..sort((a, b) => a.arrivalTime.compareTo(b.arrivalTime));
  if (sorted.isEmpty) return [];

  final start = sorted.first.arrivalTime;
  final spots = <FlSpot>[];
  for (final segment in sorted) {
    final value = secondary ? metric.secondaryValueFor(segment) : metric.valueFor(segment);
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
    final secondarySpots = buildSegmentChartSpots(segments, _metric, secondary: true);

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
              '${_metric.label} (${_metric.unit})'
              '${secondarySpots.isNotEmpty ? ' · ${_metric.secondaryLabel} (${_metric.secondaryUnit})' : ''} | $timeRange',
              style: TextStyle(fontSize: 12, color: Colors.grey[700]),
            ),
            if (secondarySpots.isNotEmpty) ...[
              const SizedBox(height: 4),
              _legend(),
            ],
            const SizedBox(height: 8),
            if (spots.isEmpty && secondarySpots.isEmpty)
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
                  child: _buildChart(spots, secondarySpots, start, end),
                ),
              ),
          ],
        ),
      ),
    );
  }

  /// Line-style legend (#122): maps solid/dashed swatches to the primary and
  /// secondary series. Only shown when a secondary series has data.
  Widget _legend() {
    final color = Theme.of(context).colorScheme.primary;
    const labelStyle = TextStyle(fontSize: 11);
    return Wrap(
      spacing: 16,
      runSpacing: 4,
      crossAxisAlignment: WrapCrossAlignment.center,
      children: [
        Row(
          mainAxisSize: MainAxisSize.min,
          children: [
            _LineSwatch(color: color),
            const SizedBox(width: 6),
            Text('${_metric.label} (${_metric.unit})', style: labelStyle),
          ],
        ),
        Row(
          mainAxisSize: MainAxisSize.min,
          children: [
            _LineSwatch(color: color.withValues(alpha: 0.55), dashed: true),
            const SizedBox(width: 6),
            Text('${_metric.secondaryLabel} (${_metric.secondaryUnit})', style: labelStyle),
          ],
        ),
      ],
    );
  }

  Widget _buildChart(List<FlSpot> spots, List<FlSpot> secondarySpots, DateTime start, DateTime end) {
    final hours = end.difference(start).inSeconds / 3600;
    final minX = hours > 0 ? 0.0 : -0.5;
    final maxX = hours > 0 ? hours : 0.5;
    final color = Theme.of(context).colorScheme.primary;
    final gustColor = color.withValues(alpha: 0.55);

    // Rain with volume data (#122): dual axis — probability % left, mm right.
    // fl_chart has no native second Y axis, so overlay two charts sharing X.
    // Both reserve the same left/right title space so plot areas align.
    if (_metric == SegmentChartMetric.rain && secondarySpots.isNotEmpty) {
      return Stack(
        children: [
          Positioned.fill(
            child: _axisChart(spots, [_bar(spots, color)], start, end, minX, maxX,
                role: _AxisRole.dualPrimary),
          ),
          Positioned.fill(
            child: _axisChart(secondarySpots, [_bar(secondarySpots, gustColor, dashed: true)],
                start, end, minX, maxX, role: _AxisRole.dualSecondary),
          ),
        ],
      );
    }

    // Wind with gusts (#122): both series share the km/h axis.
    final bars = [_bar(spots, color)];
    var rangeSpots = spots;
    if (secondarySpots.isNotEmpty) {
      bars.add(_bar(secondarySpots, gustColor, dashed: true));
      rangeSpots = [...spots, ...secondarySpots];
    }
    return _axisChart(rangeSpots, bars, start, end, minX, maxX, role: _AxisRole.single);
  }

  LineChartBarData _bar(List<FlSpot> spots, Color color, {bool dashed = false}) {
    return LineChartBarData(
      spots: spots,
      isCurved: true,
      preventCurveOverShooting: true,
      color: color,
      barWidth: 2,
      dashArray: dashed ? [5, 5] : null,
      dotData: const FlDotData(show: false),
      belowBarData: BarAreaData(
        show: !dashed,
        color: color.withValues(alpha: 0.1),
      ),
    );
  }

  Widget _axisChart(
    List<FlSpot> rangeSpots,
    List<LineChartBarData> bars,
    DateTime start,
    DateTime end,
    double minX,
    double maxX, {
    required _AxisRole role,
  }) {
    final values = rangeSpots.map((spot) => spot.y).toList();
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
    // Dual-axis overlay: both charts reserve identical title space on both
    // sides; each labels only its own side, the other side stays blank.
    final leftLabels = role != _AxisRole.dualSecondary;
    final rightLabels = role == _AxisRole.dualSecondary;
    final reserveRight = role != _AxisRole.single;
    final titleStyle = const TextStyle(fontSize: 10);

    return LineChart(
      LineChartData(
        minX: minX,
        maxX: maxX,
        minY: minY,
        maxY: maxY,
        gridData: const FlGridData(show: false),
        lineTouchData: role == _AxisRole.dualSecondary
            ? const LineTouchData(enabled: false)
            : const LineTouchData(),
        titlesData: FlTitlesData(
          leftTitles: AxisTitles(
            sideTitles: SideTitles(
              showTitles: true,
              reservedSize: 42,
              interval: yInterval,
              getTitlesWidget: (value, _) => leftLabels
                  ? Text(_formatY(value), style: titleStyle)
                  : const SizedBox.shrink(),
            ),
          ),
          bottomTitles: AxisTitles(
            sideTitles: SideTitles(
              // Secondary keeps the same reserved space (blank widgets) so
              // both overlaid charts share an identical plot area.
              showTitles: hours > 0,
              reservedSize: 32,
              interval: hours > 0 ? hours / 4 : 1.0,
              getTitlesWidget: (value, _) => role == _AxisRole.dualSecondary
                  ? const SizedBox.shrink()
                  : Text(
                      _formatTime(start.add(Duration(seconds: (value * 3600).round()))),
                      style: titleStyle,
                    ),
            ),
          ),
          topTitles: const AxisTitles(sideTitles: SideTitles(showTitles: false)),
          rightTitles: AxisTitles(
            sideTitles: SideTitles(
              showTitles: reserveRight,
              reservedSize: 42,
              interval: yInterval,
              getTitlesWidget: (value, _) => rightLabels
                  ? Text(_formatY(value), style: titleStyle)
                  : const SizedBox.shrink(),
            ),
          ),
        ),
        borderData: FlBorderData(show: false),
        lineBarsData: bars,
      ),
    );
  }
}

/// Small line sample for the chart legend (#122): solid or dashed.
class _LineSwatch extends StatelessWidget {
  final Color color;
  final bool dashed;

  const _LineSwatch({required this.color, this.dashed = false});

  @override
  Widget build(BuildContext context) {
    return CustomPaint(
      size: const Size(20, 2),
      painter: _LineSwatchPainter(color, dashed),
    );
  }
}

class _LineSwatchPainter extends CustomPainter {
  final Color color;
  final bool dashed;

  _LineSwatchPainter(this.color, this.dashed);

  @override
  void paint(Canvas canvas, Size size) {
    final paint = Paint()
      ..color = color
      ..strokeWidth = 2;
    const y = 1.0;
    if (!dashed) {
      canvas.drawLine(const Offset(0, y), Offset(size.width, y), paint);
      return;
    }
    const dash = 4.0, gap = 3.0;
    var x = 0.0;
    while (x < size.width) {
      final end = (x + dash).clamp(0.0, size.width);
      canvas.drawLine(Offset(x, y), Offset(end, y), paint);
      x += dash + gap;
    }
  }

  @override
  bool shouldRepaint(covariant CustomPainter oldDelegate) => false;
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
