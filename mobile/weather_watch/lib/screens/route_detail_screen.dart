// Route detail screen — score, metrics, hourly chart, explanation.
// Includes time-aware ride score with start time picker (item 5 of #50).
// Includes route map + elevation profile (#52).

import 'dart:async';
import 'dart:convert';

import 'package:material_ui/material_ui.dart';
import 'package:url_launcher/url_launcher.dart';
import 'package:shared_preferences/shared_preferences.dart';
import 'package:flutter_map/flutter_map.dart';
import 'package:latlong2/latlong.dart';
import 'package:fl_chart/fl_chart.dart';
import '../models.dart';
import '../api_client.dart';
import '../widgets/score_badge.dart';
import '../widgets/source_icon.dart';
import '../widgets/segment_conditions_chart.dart';
import '../widgets/score_trend_chart.dart';

class RouteDetailScreen extends StatefulWidget {
  final WeatherWindow? window;
  final RouteSummary? route;

  const RouteDetailScreen({super.key, this.window, this.route});

  @override
  State<RouteDetailScreen> createState() => _RouteDetailScreenState();
}

class _RouteDetailScreenState extends State<RouteDetailScreen> {
  static const _apiEnv = String.fromEnvironment('API_ENV', defaultValue: 'prod');
  static const String _baseUrl = _apiEnv == 'qa'
      ? 'https://weather-api-qa-759946514926.europe-west2.run.app'
      : 'https://weather-api-759946514926.europe-west2.run.app';

  double _speedMultiplier = 1.0;
  DateTime _startTime = DateTime.now();
  RideScore? _rideScore;
  bool _loadingScore = false;
  String? _scoreError;

  ScoreTrend? _scoreTrend;
  bool _loadingScoreTrend = false;
  String? _scoreTrendError;
  int _scoreTrendRequest = 0;

  String? _conditionsSummary;
  Timer? _summaryDebounce;

  RouteDetail? _routeDetail;
  bool _loadingDetail = false;

  Bookmark? _bookmark; // #93 — pinned ride for the hero card

  static const double _minMultiplier = 0.8;
  static const double _maxMultiplier = 1.2;
  static const double _step = 0.05;

  ApiClient? _api;
  final MapController _mapController = MapController();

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

  @override
  void initState() {
    super.initState();
    // Default start time: 9am on the window's day if it's in the future,
    // otherwise the window's slot start.
    if (widget.window != null) {
      final slotStart = widget.window!.slotStart;
      final now = DateTime.now();
      final today = DateTime(now.year, now.month, now.day);
      final slotDay = DateTime(slotStart.year, slotStart.month, slotStart.day);
      if (slotDay.isAfter(today)) {
        _startTime = DateTime(slotStart.year, slotStart.month, slotStart.day, 9, 0);
      } else {
        _startTime = slotStart;
      }
    }
    _initApi();
  }

  @override
  void dispose() {
    _scoreTrendRequest++;
    _summaryDebounce?.cancel();
    _mapController.dispose();
    super.dispose();
  }

  Future<void> _initApi() async {
    final prefs = await SharedPreferences.getInstance();
    final apiKey = prefs.getString('api_key') ?? '';
    if (widget.route != null) {
      for (final b in _readBookmarks(prefs)) {
        if (b.routeId == widget.route!.routeId) {
          _bookmark = b;
          break;
        }
      }
    }
    if (apiKey.isEmpty || !mounted) return;
    setState(() => _api = ApiClient(baseUrl: _baseUrl, apiKey: apiKey));
    _fetchRideScore();
    _fetchConditionsSummary();
    _fetchRouteDetail();
    if (_bookmark != null) _fetchScoreTrend();
  }

  List<Bookmark> _readBookmarks(SharedPreferences prefs) {
    final json = prefs.getString('bookmarks');
    if (json == null) return [];
    return (jsonDecode(json) as List)
        .map((e) => Bookmark.fromJson(e as Map<String, dynamic>))
        .toList();
  }

  /// Star toggle (#93): bookmarked → remove; otherwise pick a preferred
  /// start (defaults to the screen's current start time) and pin to hero.
  Future<void> _toggleBookmark() async {
    final route = widget.route;
    if (route == null) return;
    final prefs = await SharedPreferences.getInstance();
    final list = _readBookmarks(prefs);
    list.removeWhere((b) => b.routeId == route.routeId);
    if (_bookmark != null) {
      await prefs.setString('bookmarks', jsonEncode(list.map((b) => b.toJson()).toList()));
      if (mounted) {
        _scoreTrendRequest++;
        setState(() {
          _bookmark = null;
          _scoreTrend = null;
          _loadingScoreTrend = false;
          _scoreTrendError = null;
        });
        ScaffoldMessenger.of(context).showSnackBar(
          const SnackBar(content: Text('Bookmark removed')),
        );
      }
      return;
    }
    final picked = await _pickDateTime(_startTime);
    if (picked == null || !mounted) return;
    final bookmark = Bookmark(routeId: route.routeId, preferredStart: picked);
    list.add(bookmark);
    await prefs.setString('bookmarks', jsonEncode(list.map((b) => b.toJson()).toList()));
    if (!mounted) return;
    setState(() => _bookmark = bookmark);
    _fetchScoreTrend();
    ScaffoldMessenger.of(context).showSnackBar(
      SnackBar(content: Text('Pinned to hero · ${bookmarkLabel(picked)}')),
    );
  }

  // Debounced so dragging the speed slider doesn't spray LLM calls.
  // Keeps the previous summary visible until the new one arrives;
  // failures leave the old text in place.
  void _fetchConditionsSummary() {
    _summaryDebounce?.cancel();
    _summaryDebounce = Timer(const Duration(milliseconds: 500), () async {
      if (_api == null || widget.route == null) return;
      try {
        final summary = await _api!.getConditionsSummary(
          widget.route!.routeId,
          startTime: _startTime,
          speedMultiplier: _speedMultiplier,
        );
        if (mounted && summary != null) {
          setState(() => _conditionsSummary = summary);
        }
      } catch (_) {}
    });
  }

  Future<void> _fetchRideScore() async {
    if (_api == null || widget.route == null) return;
    setState(() {
      _loadingScore = true;
      _scoreError = null;
    });
    try {
      final score = await _api!.getRideScore(
        widget.route!.routeId,
        startTime: _startTime,
        speedMultiplier: _speedMultiplier,
      );
      if (mounted) {
        setState(() {
          _rideScore = score;
          _loadingScore = false;
        });
      }
    } catch (e) {
      if (mounted) {
        setState(() {
          _scoreError = e.toString();
          _loadingScore = false;
        });
      }
    }
  }

  Future<void> _fetchScoreTrend() async {
    final request = ++_scoreTrendRequest;
    final api = _api;
    final routeId = widget.route?.routeId;
    final startTime = _startTime;
    final speedMultiplier = _speedMultiplier;
    if (!mounted) return;
    if (api == null || routeId == null || _bookmark == null) {
      setState(() {
        _scoreTrend = null;
        _loadingScoreTrend = false;
        _scoreTrendError = null;
      });
      return;
    }
    setState(() {
      _scoreTrend = null;
      _loadingScoreTrend = true;
      _scoreTrendError = null;
    });
    try {
      final trend = await api.getScoreTrend(
        routeId,
        startTime: startTime,
        speedMultiplier: speedMultiplier,
      );
      if (_scoreTrendRequestIsCurrent(
        request,
        routeId,
        startTime,
        speedMultiplier,
      )) {
        setState(() {
          _scoreTrend = trend;
          _loadingScoreTrend = false;
        });
      }
    } catch (e) {
      if (_scoreTrendRequestIsCurrent(
        request,
        routeId,
        startTime,
        speedMultiplier,
      )) {
        setState(() {
          _scoreTrendError = e.toString();
          _loadingScoreTrend = false;
        });
      }
    }
  }

  bool _scoreTrendRequestIsCurrent(
    int request,
    String routeId,
    DateTime startTime,
    double speedMultiplier,
  ) {
    return mounted &&
        request == _scoreTrendRequest &&
        widget.route?.routeId == routeId &&
        _bookmark?.routeId == routeId &&
        _startTime == startTime &&
        _speedMultiplier == speedMultiplier;
  }

  Future<void> _fetchRouteDetail() async {
    if (_api == null || widget.route == null) return;
    setState(() => _loadingDetail = true);
    try {
      final detail = await _api!.getRouteDetail(widget.route!.routeId);
      if (mounted) {
        setState(() {
          _routeDetail = detail;
          _loadingDetail = false;
        });
        // Fit map bounds after data loads
        if (detail.points.isNotEmpty) {
          _fitMapBounds(detail.points);
        }
      }
    } catch (e) {
      if (mounted) {
        setState(() => _loadingDetail = false);
      }
    }
  }

  void _fitMapBounds(List<RoutePoint> points) {
    if (points.isEmpty) return;
    final latLngPoints = points
        .map((p) => LatLng(p.lat, p.lon))
        .toList();
    final bounds = LatLngBounds.fromPoints(latLngPoints);
    WidgetsBinding.instance.addPostFrameCallback((_) {
      if (mounted) {
        _mapController.fitCamera(
          CameraFit.bounds(
            bounds: bounds,
            padding: const EdgeInsets.all(40),
          ),
        );
      }
    });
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
    _fetchRideScore();
    _fetchConditionsSummary();
    _fetchScoreTrend();
  }

  Future<DateTime?> _pickDateTime(DateTime initial) async {
    if (!mounted) return null;
    final picked = await showDatePicker(
      context: context,
      initialDate: initial,
      firstDate: DateTime.now(),
      lastDate: DateTime.now().add(const Duration(days: 7)),
    );
    if (picked == null || !mounted) return null;
    final time = await showTimePicker(
      context: context,
      initialTime: TimeOfDay.fromDateTime(initial),
    );
    if (time == null || !mounted) return null;
    return DateTime(picked.year, picked.month, picked.day, time.hour, time.minute);
  }

  Future<void> _pickStartTime() async {
    final picked = await _pickDateTime(_startTime);
    if (picked == null) return;
    setState(() => _startTime = picked);
    _fetchRideScore();
    _fetchConditionsSummary();
    _fetchScoreTrend();
  }

  @override
  Widget build(BuildContext context) {
    final route = widget.route;
    final window = widget.window;
    final title = window?.routeName ?? route?.routeName ?? 'Route';
    return Scaffold(
      appBar: AppBar(
        title: Text(title),
        actions: [
          if (widget.route != null)
            IconButton(
              icon: Icon(_bookmark != null ? Icons.star : Icons.star_border),
              tooltip: _bookmark != null ? 'Remove bookmark' : 'Pin to hero',
              onPressed: _toggleBookmark,
            ),
        ],
      ),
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
                    // Speed override + start time picker
                    const SizedBox(height: 12),
                    Row(
                      mainAxisAlignment: MainAxisAlignment.center,
                      children: [
                        Text('Speed: ', style: const TextStyle(fontSize: 12, color: Colors.grey)),
                        IconButton(
                          icon: const Icon(Icons.remove_circle_outline, size: 20),
                          onPressed: _speedMultiplier > _minMultiplier
                              ? () => _adjustSpeed(-_step)
                              : null,
                          tooltip: 'Slower',
                        ),
                        Text(
                          '${route.predictedSpeedKmh?.toStringAsFixed(0) ?? "—"} km/h '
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
                    const SizedBox(height: 8),
                    // Start time picker
                    OutlinedButton.icon(
                      onPressed: _pickStartTime,
                      icon: const Icon(Icons.schedule, size: 18),
                      label: Text(
                        'Start: ${_startTime.day}/${_startTime.month} ${_startTime.hour.toString().padLeft(2, '0')}:${_startTime.minute.toString().padLeft(2, '0')}',
                      ),
                    ),
                  ],
                ),
              ),
            ),
            const SizedBox(height: 16),
          ],

          // Time-aware ride score section
          if (route != null) ...[
            if (_loadingScore)
              const Center(child: Padding(
                padding: EdgeInsets.all(24),
                child: CircularProgressIndicator(),
              )),
            if (_scoreError != null)
              Card(
                color: Colors.red.withValues(alpha: 0.1),
                child: Padding(
                  padding: const EdgeInsets.all(16),
                  child: Text('Score error: $_scoreError', style: const TextStyle(color: Colors.red)),
                ),
              ),
            if (_rideScore != null) ...[
              // Overall score header
              Card(
                child: Padding(
                  padding: const EdgeInsets.all(16),
                  child: Row(
                    children: [
                      ScoreBadge(score: _rideScore!.overallScore, size: 72),
                      const SizedBox(width: 16),
                      Expanded(
                        child: Column(
                          crossAxisAlignment: CrossAxisAlignment.start,
                          children: [
                            Text(
                              'RideCast score',
                              style: const TextStyle(fontSize: 16, fontWeight: FontWeight.bold),
                            ),
                            const SizedBox(height: 4),
                            Text(
                              '${_rideScore!.totalDurationHours.toStringAsFixed(1)}h ride · '
                              '${_rideScore!.predictedSpeedKmh.toStringAsFixed(0)} km/h'
                              '${_darknessSummary()}',
                              style: TextStyle(color: Colors.grey[600]),
                            ),
                          ],
                        ),
                      ),
                    ],
                  ),
                ),
              ),
              if (_conditionsSummary != null) ...[
                Padding(
                  padding: const EdgeInsets.symmetric(horizontal: 4),
                  child: Text(
                    _conditionsSummary!,
                    style: TextStyle(
                      color: Colors.grey[700],
                      fontStyle: FontStyle.italic,
                    ),
                  ),
                ),
                const SizedBox(height: 16),
              ],
              // Segment breakdown
              const Text(
                'Segment conditions',
                style: TextStyle(fontSize: 16, fontWeight: FontWeight.bold),
              ),
              const SizedBox(height: 8),
              ..._rideScore!.segments.map((seg) => _segmentRow(seg)),
              const SizedBox(height: 8),
              SegmentConditionsChart(segments: _rideScore!.segments),
            ],
          ],

          // Legacy weather window section (if available)
          if (window != null) ...[
            const SizedBox(height: 16),
            const Divider(),
            const SizedBox(height: 16),
            const Text(
              'Slot weather',
              style: TextStyle(fontSize: 16, fontWeight: FontWeight.bold),
            ),
            const SizedBox(height: 12),
            Column(
              crossAxisAlignment: CrossAxisAlignment.start,
              children: [
                Text(
                  _slotTimeLabel(window),
                  style: const TextStyle(fontSize: 16, fontWeight: FontWeight.w500),
                ),
                const SizedBox(height: 4),
                ..._visibleFlags(window).map((flag) => Text(
                  flag,
                  style: TextStyle(color: Colors.grey[600]),
                )),
              ],
            ),
            const SizedBox(height: 24),
            GridView.count(
              shrinkWrap: true,
              physics: const NeverScrollableScrollPhysics(),
              crossAxisCount: 2,
              mainAxisSpacing: 12,
              crossAxisSpacing: 12,
              childAspectRatio: 2.5,
              children: [
                _metricTile('Rain', '${window.precipProb ?? 0}%', Icons.water_drop, _rainColor(window)),
                _metricTile('Wind', '${window.windKmh?.toStringAsFixed(0) ?? "—"} km/h', Icons.air, _windColor(window.windKmh, window.gustKmh)),
                _metricTile('Temp', '${window.tempC?.toStringAsFixed(0) ?? "—"}°C', Icons.thermostat, _tempColor(window.tempC)),
                _metricTile('Gusts', '${window.gustKmh?.toStringAsFixed(0) ?? "—"} km/h', Icons.storm, _gustColor(window.gustKmh)),
              ],
            ),
          ] else if (route == null) ...[
            const Center(
              child: Padding(
                padding: EdgeInsets.all(32),
                child: Text('No route data available'),
              ),
            ),
          ],

          if (route != null && _bookmark != null) ...[
            const SizedBox(height: 16),
            ScoreTrendChart(
              trend: _scoreTrend,
              isLoading: _loadingScoreTrend,
              error: _scoreTrendError,
            ),
          ],

          // Route map + elevation profile + description (#52)
          if (route != null) ...[
            const SizedBox(height: 16),
            const Divider(),
            const SizedBox(height: 16),
            if (_loadingDetail)
              const Center(child: Padding(
                padding: EdgeInsets.all(24),
                child: CircularProgressIndicator(),
              ))
            else if (_routeDetail != null && _routeDetail!.points.isNotEmpty) ...[
              // Map
              const Text(
                'Route map',
                style: TextStyle(fontSize: 16, fontWeight: FontWeight.bold),
              ),
              const SizedBox(height: 8),
              if (route.externalUrl != null) ...[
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
                const SizedBox(height: 8),
              ],
              Card(
                clipBehavior: Clip.antiAlias,
                child: AspectRatio(
                  aspectRatio: 1,
                  child: FlutterMap(
                    mapController: _mapController,
                    options: MapOptions(
                      initialCenter: LatLng(
                        _routeDetail!.points.first.lat,
                        _routeDetail!.points.first.lon,
                      ),
                      initialZoom: 12,
                    ),
                    children: [
                      TileLayer(
                        urlTemplate: 'https://tile.openstreetmap.org/{z}/{x}/{y}.png',
                        userAgentPackageName: 'com.ridecast.app',
                      ),
                      PolylineLayer(
                        polylines: [
                          Polyline(
                            points: _routeDetail!.points
                                .map((p) => LatLng(p.lat, p.lon))
                                .toList(),
                            color: _sourceColor,
                            strokeWidth: 4,
                          ),
                        ],
                      ),
                    ],
                  ),
                ),
              ),
              const SizedBox(height: 16),
              // Elevation profile
              const Text(
                'Elevation profile',
                style: TextStyle(fontSize: 16, fontWeight: FontWeight.bold),
              ),
              const SizedBox(height: 8),
              Card(
                child: Padding(
                  padding: const EdgeInsets.all(16),
                  child: SizedBox(
                    height: 150,
                    child: _buildElevationChart(),
                  ),
                ),
              ),
              // Description
              if (_routeDetail!.description != null && _routeDetail!.description!.isNotEmpty) ...[
                const SizedBox(height: 16),
                Card(
                  child: Padding(
                    padding: const EdgeInsets.all(16),
                    child: Column(
                      crossAxisAlignment: CrossAxisAlignment.start,
                      children: [
                        const Text(
                          'Description',
                          style: TextStyle(fontSize: 14, fontWeight: FontWeight.bold),
                        ),
                        const SizedBox(height: 8),
                        Text(
                          _routeDetail!.description!,
                          style: TextStyle(color: Colors.grey[700]),
                        ),
                      ],
                    ),
                  ),
                ),
              ],
            ] else ...[
              const Card(
                child: Padding(
                  padding: EdgeInsets.all(16),
                  child: Text('No map data available for this route'),
                ),
              ),
            ],
          ],
        ],
      ),
    );
  }

  Widget _buildElevationChart() {
    final points = _routeDetail!.points;
    final elevations = points.where((p) => p.elevation != null).map((p) => p.elevation!).toList();
    if (elevations.isEmpty) {
      return const Center(child: Text('No elevation data'));
    }

    final minElev = elevations.reduce((a, b) => a < b ? a : b);
    final maxElev = elevations.reduce((a, b) => a > b ? a : b);
    final range = maxElev - minElev;
    final padding = range * 0.1 > 10 ? range * 0.1 : 10.0;

    final spots = <FlSpot>[];
    for (int i = 0; i < points.length; i++) {
      final p = points[i];
      if (p.elevation != null) {
        spots.add(FlSpot(i.toDouble(), p.elevation!));
      }
    }

    return LineChart(
      LineChartData(
        // Clamp minY to 0 — elevation below sea level is not meaningful for cycling
        minY: (minElev - padding).clamp(0.0, double.infinity),
        maxY: maxElev + padding,
        gridData: const FlGridData(show: false),
        titlesData: FlTitlesData(
          leftTitles: AxisTitles(
            sideTitles: SideTitles(
              showTitles: true,
              reservedSize: 56,
              interval: (maxElev - minElev) / 3 > 100 ? 500 : 250,
              getTitlesWidget: (value, meta) {
                return Text('${value.toInt()}m', style: const TextStyle(fontSize: 10));
              },
            ),
          ),
          bottomTitles: const AxisTitles(
            sideTitles: SideTitles(showTitles: false),
          ),
          topTitles: const AxisTitles(sideTitles: SideTitles(showTitles: false)),
          rightTitles: const AxisTitles(sideTitles: SideTitles(showTitles: false)),
        ),
        borderData: FlBorderData(show: false),
        lineBarsData: [
          LineChartBarData(
            spots: spots,
            isCurved: false,
            color: _sourceColor,
            barWidth: 2,
            dotData: const FlDotData(show: false),
            belowBarData: BarAreaData(
              show: true,
              color: _sourceColor.withValues(alpha: 0.1),
            ),
          ),
        ],
      ),
    );
  }

  String _slotTimeLabel(WeatherWindow window) {
    final now = DateTime.now();
    final today = DateTime(now.year, now.month, now.day);
    final slotDay = DateTime(window.slotStart.year, window.slotStart.month, window.slotStart.day);
    final diff = slotDay.difference(today).inDays;
    
    final dayLabel = diff == 0 ? 'today' : diff == 1 ? 'tomorrow' : '${window.slotStart.day}/${window.slotStart.month}';
    final hour = window.slotStart.hour;
    final hour12 = hour == 0 ? 12 : hour > 12 ? hour - 12 : hour;
    final ampm = hour >= 12 ? 'pm' : 'am';
    
    return 'Best slot $dayLabel from $hour12$ampm';
  }

  List<String> _visibleFlags(WeatherWindow window) {
    return window.flags.where((f) => f.toLowerCase() != 'dry').toList();
  }

  Widget _segmentRow(SegmentScore seg) {
    // API returns UTC times; convert to device local time for display
    final localArrival = seg.arrivalTime.toLocal();
    final hour = localArrival.hour.toString().padLeft(2, '0');
    final min = localArrival.minute.toString().padLeft(2, '0');
    return Card(
      margin: const EdgeInsets.only(bottom: 4),
      child: Padding(
        padding: const EdgeInsets.symmetric(horizontal: 12, vertical: 8),
        child: Row(
          children: [
            SizedBox(
              width: 48,
              child: Text(
                '$hour:$min',
                style: const TextStyle(fontWeight: FontWeight.bold, fontSize: 14),
              ),
            ),
            // Darkness indicator (issue #72) — moon only, daylight needs no icon
            if (seg.isDay == 0)
              const Padding(
                padding: EdgeInsets.only(right: 4),
                child: Icon(Icons.dark_mode_outlined, size: 16, color: Colors.indigo),
              ),
            const SizedBox(width: 8),
            // Weather condition icon
            if (seg.weatherCode != null)
              Icon(
                _weatherIcon(seg.weatherCode!),
                size: 20,
                color: _weatherColor(seg.weatherCode!),
              ),
            const SizedBox(width: 8),
            Expanded(
              child: Row(
                children: [
                  if (seg.tempC != null) ...[
                    Icon(Icons.thermostat, size: 16, color: _tempColor(seg.tempC)),
                    const SizedBox(width: 2),
                    Text('${seg.tempC!.toStringAsFixed(0)}°', style: const TextStyle(fontSize: 12)),
                    const SizedBox(width: 8),
                  ],
                  if (seg.precipProb != null && seg.precipProb! > 0) ...[
                    Icon(Icons.water_drop, size: 16, color: _rainColorFromProb(seg.precipProb)),
                    const SizedBox(width: 2),
                    Text('${seg.precipProb}%', style: const TextStyle(fontSize: 12)),
                    const SizedBox(width: 8),
                  ],
                  if (seg.windKmh != null && seg.windKmh! > 0) ...[
                    // Wind direction arrow (issue #70) — color conveys head/tail/crosswind
                    if (seg.travelBearing != null && seg.windDirection != null)
                      _windArrow(seg),
                    Icon(Icons.air, size: 16, color: seg.windKmh! > 25 ? Colors.orange : Colors.grey[600]),
                    const SizedBox(width: 2),
                    Text('${seg.windKmh!.round()} km/h', style: const TextStyle(fontSize: 12)),
                    const SizedBox(width: 8),
                  ],
                ],
              ),
            ),
            ScoreBadge(score: seg.score, size: 32),
          ],
        ),
      ),
    );
  }

  /// "% in darkness" summary for the ride score header (issue #72).
  /// Hidden when no segment is dark or is_day data is missing (pre-migration rows).
  String _darknessSummary() {
    final withData = _rideScore!.segments.where((s) => s.isDay != null).toList();
    if (withData.isEmpty) return '';
    final dark = withData.where((s) => s.isDay == 0).length;
    if (dark == 0) return '';
    return ' · ${(dark / withData.length * 100).round()}% in darkness';
  }

  /// Wind direction arrow rotated relative to travel direction.
  /// Arrow points where wind PUSHES the rider (not where it comes from).
  /// Headwind = arrow points backward (against travel), tailwind = forward.
  /// Size and opacity scale with wind speed (light wind = smaller/lighter).
  Widget _windArrow(SegmentScore seg) {
    final windKmh = seg.windKmh ?? 0;
    // Size scales with wind speed: 12px at 0km/h, 24px at 40+km/h
    final size = (12 + (windKmh / 40 * 12)).clamp(12.0, 24.0);
    // Opacity scales with wind speed: 0.3 at 0km/h, 1.0 at 20+km/h
    final opacity = (0.3 + (windKmh / 20 * 0.7)).clamp(0.3, 1.0);

    // Rotation: direction wind pushes rider, relative to travel direction.
    // windDirection = where wind comes FROM. Add 180° to get where it pushes TO.
    // 0° = pushes forward (tailwind), 180° = pushes backward (headwind),
    // 90° = pushes right, 270° = pushes left.
    final relativeBearing = ((seg.windDirection! - seg.travelBearing! + 180) % 360 + 360) % 360;

    return Tooltip(
      message: '${seg.relativeWind ?? ""} (${seg.relativeWindAngle?.toStringAsFixed(0) ?? ""}°)',
      child: Transform.rotate(
        angle: relativeBearing * 3.14159 / 180,
        child: Icon(
          Icons.navigation,
          size: size,
          color: _relativeWindColor(seg.relativeWind ?? '').withValues(alpha: opacity),
        ),
      ),
    );
  }

  Color _relativeWindColor(String relativeWind) {
    switch (relativeWind) {
      case 'headwind': return Colors.red;
      case 'tailwind': return Colors.green;
      case 'crosswind': return Colors.orange;
      default: return Colors.grey;
    }
  }

  // Open-Meteo weather code to icon mapping
  IconData _weatherIcon(int code) {
    if (code == 0) return Icons.wb_sunny; // Clear sky
    if (code == 1 || code == 2) return Icons.cloud_queue; // Partly cloudy
    if (code == 3) return Icons.cloud; // Overcast
    if (code == 45 || code == 48) return Icons.foggy; // Fog
    if (code >= 51 && code <= 57) return Icons.grain; // Drizzle
    if (code >= 61 && code <= 67) return Icons.water_drop; // Rain
    if (code >= 71 && code <= 77) return Icons.ac_unit; // Snow
    if (code >= 80 && code <= 82) return Icons.umbrella; // Rain showers
    if (code == 85 || code == 86) return Icons.ac_unit; // Snow showers
    if (code >= 95) return Icons.thunderstorm; // Thunderstorm
    return Icons.cloud;
  }

  Color _weatherColor(int code) {
    if (code == 0) return Colors.orange; // Clear
    if (code <= 3) return Colors.blueGrey; // Cloudy
    if (code == 45 || code == 48) return Colors.grey; // Fog
    if (code >= 51 && code <= 67) return Colors.blue; // Drizzle/Rain
    if (code >= 71 && code <= 77) return Colors.lightBlue; // Snow
    if (code >= 80 && code <= 86) return Colors.blue; // Showers
    if (code >= 95) return Colors.purple; // Thunderstorm
    return Colors.grey;
  }

  Color _rainColorFromProb(int? prob) {
    if (prob == null) return Colors.grey;
    if (prob < 30) return Colors.green;
    if (prob <= 50) return Colors.orange;
    return Colors.red;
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
    return _rainColorFromProb(w.precipProb);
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
