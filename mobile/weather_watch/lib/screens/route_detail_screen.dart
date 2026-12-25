// Route detail screen — score, metrics, hourly chart, explanation.

import 'package:material_ui/material_ui.dart';
import 'package:fl_chart/fl_chart.dart';
import 'package:url_launcher/url_launcher.dart';
import '../models.dart';
import '../widgets/score_badge.dart';
import '../widgets/source_icon.dart';

class RouteDetailScreen extends StatefulWidget {
  final WeatherWindow? window;
  final RouteSummary? route;

  const RouteDetailScreen({super.key, this.window, this.route});

  @override
  State<RouteDetailScreen> createState() => _RouteDetailScreenState();
}

class _RouteDetailScreenState extends State<RouteDetailScreen> {
  double _speedMultiplier = 1.0;

  static const double _minMultiplier = 0.8;
  static const double _maxMultiplier = 1.2;
  static const double _step = 0.05;

  String get _sourceLabel {
    if (widget.route == null) return '';
    return widget.route!.source.toUpperCase();
  }

  Color get _sourceColor {
    if (widget.route == null) return Colors.grey;
    switch (widget.route!.source) {
      case 'strava': return const Color(0xFFFC4C02);
      case 'komoot': return const Color(0xFF5B9BD5);
      case 'rwgps': return const Color(0xFF2E7D32);
      default: return Colors.grey;
    }
  }

  Future<void> _openExternal() async {
    if (widget.route?.externalUrl != null) {
      final uri = Uri.parse(widget.route!.externalUrl!);
      if (await canLaunchUrl(uri)) {
        await launchUrl(uri, mode: LaunchMode.externalApplication);
      }
    }
  }

  void _adjustSpeed(double delta) {
    setState(() {
      _speedMultiplier = (_speedMultiplier + delta).clamp(_minMultiplier, _maxMultiplier);
    });
  }

  @override
  Widget build(BuildContext context) {
    final route = widget.route;
    final window = widget.window;
    final title = window?.routeName ?? route?.routeName ?? 'Route';
    return Scaffold(
      appBar: AppBar(title: Text(title)),
      body: ListView(
        padding: const EdgeInsets.all(16),
        children: [
          // Route metadata (when available)
          if (route != null) ...[
            Card(
              child: Padding(
                padding: const EdgeInsets.all(16),
                child: Column(
                  children: [
                    Row(
                      children: [
                        SourceIcon(source: route.source, radius: 20),
                        const SizedBox(width: 12),
                        Expanded(
                          child: _metaItem('Distance', '${route.distanceKm.toStringAsFixed(0)} km'),
                        ),
                        if (route.elevationGain != null)
                          Expanded(
                            child: _metaItem('Elevation', '${route.elevationGain!.toStringAsFixed(0)} m'),
                          ),
                        Expanded(
                          child: _metaItem('Type', route.typeLabel),
                        ),
                        Expanded(
                          child: _metaItem('Surface', route.surfaceClass),
                        ),
                      ],
                    ),
                    // Speed override (item 2: speed override)
                    if (route.predictedSpeedKmh != null) ...[
                      const SizedBox(height: 12),
                      Row(
                        mainAxisAlignment: MainAxisAlignment.center,
                        children: [
                          Text(
                            'Speed: ',
                            style: const TextStyle(fontSize: 12, color: Colors.grey),
                          ),
                          IconButton(
                            icon: const Icon(Icons.remove_circle_outline, size: 20),
                            onPressed: _speedMultiplier > _minMultiplier
                                ? () => _adjustSpeed(-_step)
                                : null,
                            tooltip: 'Slower',
                          ),
                          Text(
                            '${route.predictedSpeedKmh!.toStringAsFixed(0)} km/h '
                            '(${_speedMultiplier.toStringAsFixed(2)}x)',
                            style: const TextStyle(fontWeight: FontWeight.bold, fontSize: 14),
                          ),
                          IconButton(
                            icon: const Icon(Icons.add_circle_outline, size: 20),
                            onPressed: _speedMultiplier < _maxMultiplier
                                ? () => _adjustSpeed(_step)
                                : null,
                            tooltip: 'Faster',
                          ),
                        ],
                      ),
                      if (route.speedConfidence != null)
                        Text(
                          'Confidence: ${route.speedConfidence}',
                          style: const TextStyle(fontSize: 11, color: Colors.grey),
                          textAlign: TextAlign.center,
                        ),
                    ],
                    if (route.externalUrl != null) ...[
                      const SizedBox(height: 12),
                      SizedBox(
                        width: double.infinity,
                        child: OutlinedButton.icon(
                          onPressed: _openExternal,
                          icon: Icon(Icons.open_in_new, size: 18, color: _sourceColor),
                          label: Text('View on $_sourceLabel', style: TextStyle(color: _sourceColor)),
                          style: OutlinedButton.styleFrom(
                            side: BorderSide(color: _sourceColor),
                          ),
                        ),
                      ),
                    ],
                  ],
                ),
              ),
            ),
            const SizedBox(height: 16),
          ],
          // Weather section (only when window available)
          if (window != null) ...[
            // Score header
            Row(
              children: [
                ScoreBadge(score: window.score, size: 72),
                const SizedBox(width: 16),
                Expanded(
                  child: Column(
                    crossAxisAlignment: CrossAxisAlignment.start,
                    children: [
                      Text(
                        '${window.day} · ${window.timeRange}',
                        style: const TextStyle(fontSize: 16),
                      ),
                      const SizedBox(height: 4),
                      Text(
                        window.flags.isEmpty
                            ? 'Good riding conditions'
                            : window.flags.join(' · '),
                        style: TextStyle(color: Colors.grey[600]),
                      ),
                    ],
                  ),
                ),
              ],
            ),
            const SizedBox(height: 24),
            // Metric tiles
            GridView.count(
              shrinkWrap: true,
              physics: const NeverScrollableScrollPhysics(),
              crossAxisCount: 2,
              mainAxisSpacing: 12,
              crossAxisSpacing: 12,
              childAspectRatio: 2.5,
              children: [
                _metricTile(
                  'Rain',
                  '${window.precipProb ?? 0}%',
                  Icons.water_drop,
                  _rainColor(window),
                ),
                _metricTile(
                  'Wind',
                  '${window.windKmh?.toStringAsFixed(0) ?? "—"} km/h',
                  Icons.air,
                  _windColor(window.windKmh, window.gustKmh),
                ),
                _metricTile(
                  'Temp',
                  '${window.tempC?.toStringAsFixed(0) ?? "—"}°C',
                  Icons.thermostat,
                  _tempColor(window.tempC),
                ),
                _metricTile(
                  'Gusts',
                  '${window.gustKmh?.toStringAsFixed(0) ?? "—"} km/h',
                  Icons.storm,
                  _gustColor(window.gustKmh),
                ),
              ],
            ),
            const SizedBox(height: 24),
            // Hourly chart
            const Text(
              'Hourly score',
              style: TextStyle(fontSize: 18, fontWeight: FontWeight.bold),
            ),
            const SizedBox(height: 12),
            SizedBox(
              height: 200,
              child: Card(
                child: Padding(
                  padding: const EdgeInsets.all(16),
                  child: LineChart(
                    LineChartData(
                      lineBarsData: [
                        LineChartBarData(
                          spots: [
                            const FlSpot(0, 7),
                            const FlSpot(1, 8),
                            FlSpot(2, window.score),
                            const FlSpot(3, 6),
                          ],
                          isCurved: true,
                          color: Colors.blue,
                          barWidth: 3,
                        ),
                      ],
                      titlesData: FlTitlesData(
                        bottomTitles: AxisTitles(
                          sideTitles: SideTitles(
                            showTitles: true,
                            interval: 1,
                            getTitlesWidget: (value, meta) {
                              final hour = window.slotStart.hour + value.toInt();
                              return Padding(
                                padding: const EdgeInsets.only(top: 4),
                                child: Text(
                                  '${hour % 24}h',
                                  style: const TextStyle(fontSize: 10),
                                ),
                              );
                            },
                          ),
                        ),
                        leftTitles: const AxisTitles(sideTitles: SideTitles(showTitles: false)),
                        topTitles: const AxisTitles(sideTitles: SideTitles(showTitles: false)),
                        rightTitles: const AxisTitles(sideTitles: SideTitles(showTitles: false)),
                      ),
                      gridData: const FlGridData(show: false),
                      borderData: FlBorderData(show: false),
                    ),
                  ),
                ),
              ),
            ),
          ] else ...[
            const Center(
              child: Padding(
                padding: EdgeInsets.all(32),
                child: Text('No upcoming weather windows for this route'),
              ),
            ),
          ],
        ],
      ),
    );
  }

  // #59: Colour thresholds
  Color _tempColor(double? t) {
    if (t == null) return Colors.grey;
    if (t >= 17 && t <= 27) return Colors.green;
    if ((t >= 7 && t < 17) || (t > 27 && t <= 32)) return Colors.orange;
    return Colors.red;
  }

  Color _windColor(double? wind, double? gust) {
    if (wind == null) return Colors.grey;
    final g = gust ?? 0;
    if (wind <= 10 && g < 20) return Colors.green;
    if (wind <= 25 && g <= 35) return Colors.orange;
    return Colors.red;
  }

  Color _gustColor(double? gust) {
    if (gust == null) return Colors.grey;
    if (gust < 20) return Colors.green;
    if (gust <= 35) return Colors.orange;
    return Colors.red;
  }

  Color _rainColor(WeatherWindow w) {
    final prob = w.precipProb ?? 0;
    // Simplified: green if dry or low chance, amber if moderate, red if high
    if (prob < 30) return Colors.green;
    if (prob <= 50) return Colors.orange;
    return Colors.red;
  }

  Widget _metaItem(String label, String value) {
    return Column(
      crossAxisAlignment: CrossAxisAlignment.start,
      children: [
        Text(label, style: const TextStyle(fontSize: 11, color: Colors.grey)),
        const SizedBox(height: 2),
        Text(value, style: const TextStyle(fontWeight: FontWeight.bold, fontSize: 14)),
      ],
    );
  }

  Widget _metricTile(String label, String value, IconData icon, Color color) {
    return Card(
      child: Padding(
        padding: const EdgeInsets.all(12),
        child: Row(
          children: [
            Icon(icon, size: 24, color: color),
            const SizedBox(width: 8),
            Column(
              crossAxisAlignment: CrossAxisAlignment.start,
              mainAxisAlignment: MainAxisAlignment.center,
              children: [
                Text(label, style: const TextStyle(fontSize: 11, color: Colors.grey)),
                Text(
                  value,
                  style: TextStyle(
                    fontWeight: FontWeight.bold,
                    color: color,
                  ),
                ),
              ],
            ),
          ],
        ),
      ),
    );
  }
}
