// Home screen — "This Week": hero card + window cards grouped by day.

import 'package:material_ui/material_ui.dart';
import 'package:geolocator/geolocator.dart';
import '../models.dart';
import '../widgets/route_card.dart';
import '../widgets/score_badge.dart';
import 'route_detail_screen.dart';

class HomeScreen extends StatefulWidget {
  final List<WeatherWindow> windows;
  final List<RouteSummary> routes;
  final Position? userPosition;
  final FilterState filters;
  final ValueChanged<FilterState> onFiltersChanged;
  final VoidCallback onOpenFilterSheet;
  final Future<void> Function() onRefresh;

  const HomeScreen({
    super.key,
    required this.windows,
    required this.routes,
    this.userPosition,
    required this.filters,
    required this.onFiltersChanged,
    required this.onOpenFilterSheet,
    required this.onRefresh,
  });

  @override
  State<HomeScreen> createState() => _HomeScreenState();
}

class _HomeScreenState extends State<HomeScreen> {
  DateTime? _pickedDate;

  // Default cycling start time — hide slots before 9am
  static const int _defaultStartHour = 9;

  List<WeatherWindow> _filterWindows() {
    final now = DateTime.now();
    final pos = widget.userPosition;
    final filters = widget.filters;
    return widget.windows.where((w) {
      // Hide early morning slots (before 9am default start)
      if (w.slotStart.hour < _defaultStartHour) return false;

      // Time filter
      bool timeMatch;
      switch (filters.timeFilter) {
        case 'now':
          timeMatch = w.slotEnd.isAfter(now);
          break;
        case '+2h':
          final target = now.add(const Duration(hours: 2));
          timeMatch = w.slotStart.isBefore(target) && w.slotEnd.isAfter(now);
          break;
        case '+6h':
          final target = now.add(const Duration(hours: 6));
          timeMatch = w.slotStart.isBefore(target) && w.slotEnd.isAfter(now);
          break;
        case 'tomorrow':
          final tomorrow = DateTime(now.year, now.month, now.day + 1);
          final dayAfter = tomorrow.add(const Duration(days: 1));
          timeMatch = !w.slotStart.isBefore(tomorrow) && w.slotStart.isBefore(dayAfter);
          break;
        case 'date':
          if (_pickedDate == null) {
            timeMatch = true;
          } else {
            timeMatch = w.day == '${_pickedDate!.year}-${_pickedDate!.month.toString().padLeft(2, '0')}-${_pickedDate!.day.toString().padLeft(2, '0')}';
          }
          break;
        default:
          timeMatch = true;
      }
      if (!timeMatch) return false;

      // Route-level filters (distance, surface, elevation)
      final route = _findRoute(w.routeId);
      if (route != null) {
        // Distance range
        if (filters.distanceRange != null) {
          final d = route.distanceKm;
          switch (filters.distanceRange) {
            case '<50':
              if (d >= 50) return false;
              break;
            case '50-100':
              if (d < 50 || d >= 100) return false;
              break;
            case '100-150':
              if (d < 100 || d >= 150) return false;
              break;
            case '>150':
              if (d < 150) return false;
              break;
          }
        }
        // Surface
        if (filters.surface != null && route.surfaceClass != filters.surface) {
          return false;
        }
        // Max elevation
        if (filters.maxElevation != null &&
            route.elevationGain != null &&
            route.elevationGain! > filters.maxElevation!) {
          return false;
        }
      }

      // Near me filter
      if (filters.nearMeOnly && pos != null) {
        if (route == null) return false;
        final dist = route.distanceFrom(pos.latitude, pos.longitude);
        if (dist == null || dist > 200) return false; // within 200km
      }
      return true;
    }).toList();
  }

  Future<void> _pickDate() async {
    final picked = await showDatePicker(
      context: context,
      initialDate: _pickedDate ?? DateTime.now(),
      firstDate: DateTime.now(),
      lastDate: DateTime.now().add(const Duration(days: 7)),
    );
    if (picked != null) {
      setState(() {
        _pickedDate = picked;
        widget.onFiltersChanged(widget.filters.copyWith(timeFilter: 'date'));
      });
    }
  }

  RouteSummary? _findRoute(String routeId) {
    try {
      return widget.routes.firstWhere((r) => r.routeId == routeId);
    } catch (_) {
      return null;
    }
  }

  double? _distanceFromUser(WeatherWindow w) {
    final pos = widget.userPosition;
    if (pos == null) return null;
    final route = _findRoute(w.routeId);
    if (route == null) return null;
    return route.distanceFrom(pos.latitude, pos.longitude);
  }

  Widget _weatherIcon(WeatherWindow w) {
    final flags = w.flags.map((f) => f.toLowerCase()).toList();
    IconData icon;
    Color color;
    if (flags.any((f) => f.contains('wet') || f.contains('rain'))) {
      icon = Icons.water_drop;
      color = Colors.blue;
    } else if (flags.any((f) => f.contains('gust') || f.contains('wind'))) {
      icon = Icons.air;
      color = Colors.orange;
    } else if (flags.any((f) => f.contains('cold') || f.contains('ice') || f.contains('snow'))) {
      icon = Icons.ac_unit;
      color = Colors.blueGrey;
    } else {
      icon = Icons.wb_sunny;
      color = Colors.amber;
    }
    return Icon(icon, size: 20, color: color);
  }

  Color _heroBackgroundColor(WeatherWindow w) {
    final flags = w.flags.map((f) => f.toLowerCase()).toList();
    if (flags.any((f) => f.contains('wet') || f.contains('rain'))) {
      return Colors.blue[50]!;
    } else if (flags.any((f) => f.contains('cold') || f.contains('ice') || f.contains('snow'))) {
      return Colors.blueGrey[50]!;
    } else if (flags.any((f) => f.contains('gust') || f.contains('wind'))) {
      return Colors.orange[50]!;
    } else {
      // Sunny / dry
      return Colors.amber[50]!;
    }
  }

  Widget _heroMetric(IconData icon, String label) {
    return Row(
      mainAxisSize: MainAxisSize.min,
      children: [
        Icon(icon, size: 14, color: Colors.grey[600]),
        const SizedBox(width: 2),
        Text(label, style: TextStyle(fontSize: 12, color: Colors.grey[600])),
      ],
    );
  }

  String _relativeDayLabel(String day) {
    final now = DateTime.now();
    final today = DateTime(now.year, now.month, now.day);
    final parts = day.split('-');
    final target = DateTime(
      int.parse(parts[0]),
      int.parse(parts[1]),
      int.parse(parts[2]),
    );
    final diff = target.difference(today).inDays;
    if (diff == 0) return 'Today';
    if (diff == 1) return 'Tomorrow';
    if (diff > 1) return 'In $diff days';
    if (diff == -1) return 'Yesterday';
    return day;
  }

  @override
  Widget build(BuildContext context) {
    final windows = _filterWindows();
    final filters = widget.filters;

    if (windows.isEmpty) {
      return Center(child: Text('No windows found'));
    }

    // Group by day
    final byDay = <String, List<WeatherWindow>>{};
    for (final w in windows) {
      byDay.putIfAbsent(w.day, () => []).add(w);
    }
    final days = byDay.keys.toList()..sort();

    // Sort each day's windows by score (highest first), then by distance (near first)
    for (final day in days) {
      byDay[day]!.sort((a, b) {
        final scoreCompare = b.score.compareTo(a.score);
        if (scoreCompare != 0) return scoreCompare;
        final da = _distanceFromUser(a);
        final db = _distanceFromUser(b);
        if (da != null && db != null) return da.compareTo(db);
        if (da != null) return -1;
        if (db != null) return 1;
        return 0;
      });
    }

    // Top 3 windows by score for carousel
    final topWindows = [...windows]..sort((a, b) => b.score.compareTo(a.score));
    final top3 = topWindows.take(3).toList();

    return RefreshIndicator(
      onRefresh: widget.onRefresh,
      child: ListView(
        children: [
          // Hero carousel — top 3 routes
          if (top3.isNotEmpty)
            SizedBox(
              height: 240,
              child: PageView.builder(
                itemCount: top3.length,
                itemBuilder: (context, index) {
                  final w = top3[index];
                  final route = _findRoute(w.routeId);
                  final distFromUser = _distanceFromUser(w);
                  return Padding(
                    padding: const EdgeInsets.symmetric(horizontal: 16, vertical: 8),
                    child: Card(
                      color: _heroBackgroundColor(w),
                      child: InkWell(
                        borderRadius: BorderRadius.circular(12),
                        onTap: () => Navigator.push(
                          context,
                          MaterialPageRoute(
                            builder: (_) => RouteDetailScreen(
                              window: w,
                              route: route,
                            ),
                          ),
                        ),
                        child: Padding(
                          padding: const EdgeInsets.all(20),
                          child: Row(
                            crossAxisAlignment: CrossAxisAlignment.start,
                            children: [
                              Expanded(
                                child: Column(
                                  crossAxisAlignment: CrossAxisAlignment.start,
                                  children: [
                                    Text(
                                      index == 0 ? 'Best window this week' : 'Top ${index + 1} window',
                                      style: TextStyle(
                                        fontSize: 14,
                                        color: Colors.blue[900],
                                        fontWeight: FontWeight.w500,
                                      ),
                                    ),
                                    const SizedBox(height: 8),
                                    Text(
                                      w.routeName ?? w.routeId,
                                      style: const TextStyle(
                                        fontSize: 20,
                                        fontWeight: FontWeight.bold,
                                      ),
                                    ),
                                    const SizedBox(height: 4),
                                    Text(
                                      '${_relativeDayLabel(w.day)} · ${w.timeRange}',
                                      style: TextStyle(color: Colors.grey[700]),
                                    ),
                                    const SizedBox(height: 8),
                                    // Route metrics
                                    if (route != null)
                                      Wrap(
                                        spacing: 12,
                                        runSpacing: 4,
                                        children: [
                                          _heroMetric(Icons.route, '${route.distanceKm.toStringAsFixed(0)}km'),
                                          if (route.elevationGain != null)
                                            _heroMetric(Icons.terrain, '${route.elevationGain!.toStringAsFixed(0)}m'),
                                          _heroMetric(Icons.layers, route.surfaceClass),
                                          if (distFromUser != null)
                                            _heroMetric(Icons.near_me, '${distFromUser.toStringAsFixed(0)}km away'),
                                        ],
                                      ),
                                    const SizedBox(height: 8),
                                    Wrap(
                                      spacing: 4,
                                      children: [
                                        _weatherIcon(w),
                                        ...w.flags.map((f) => Chip(
                                              label: Text(f, style: const TextStyle(fontSize: 11)),
                                              visualDensity: VisualDensity.compact,
                                              materialTapTargetSize:
                                                  MaterialTapTargetSize.shrinkWrap,
                                            )),
                                      ],
                                    ),
                                  ],
                                ),
                              ),
                              const SizedBox(width: 16),
                              ScoreBadge(score: w.score, size: 56),
                            ],
                          ),
                        ),
                      ),
                    ),
                  );
                },
              ),
            ),
          if (top3.length > 1)
            Padding(
              padding: const EdgeInsets.only(bottom: 8),
              child: Row(
                mainAxisAlignment: MainAxisAlignment.center,
                children: List.generate(top3.length, (index) {
                  return Container(
                    width: 8,
                    height: 8,
                    margin: const EdgeInsets.symmetric(horizontal: 4),
                    decoration: BoxDecoration(
                      shape: BoxShape.circle,
                      color: index == 0 ? Colors.blue : Colors.grey[300],
                    ),
                  );
                }),
              ),
            ),
          // Time filter chips + Near me toggle
          Padding(
            padding: const EdgeInsets.symmetric(horizontal: 16, vertical: 8),
            child: SingleChildScrollView(
              scrollDirection: Axis.horizontal,
              child: Row(
                children: [
                  ...['now', '+2h', '+6h', 'tomorrow'].map((f) {
                    final selected = filters.timeFilter == f;
                    return Padding(
                      padding: const EdgeInsets.only(right: 8),
                      child: FilterChip(
                        label: Text({
                          'now': 'Now',
                          '+2h': '+2h',
                          '+6h': '+6h',
                          'tomorrow': 'Tomorrow',
                        }[f]!),
                        selected: selected,
                        onSelected: (_) => widget.onFiltersChanged(
                          filters.copyWith(timeFilter: f),
                        ),
                      ),
                    );
                  }),
                  Padding(
                    padding: const EdgeInsets.only(right: 8),
                    child: FilterChip(
                      label: Text(_pickedDate != null
                          ? '${_pickedDate!.day}/${_pickedDate!.month}'
                          : 'Pick date'),
                      selected: filters.timeFilter == 'date',
                      onSelected: (_) => _pickDate(),
                    ),
                  ),
                  Padding(
                    padding: const EdgeInsets.only(left: 8),
                    child: FilterChip(
                      label: const Text('Near me'),
                      selected: filters.nearMeOnly,
                      onSelected: (v) {
                        if (widget.userPosition == null && v) {
                          ScaffoldMessenger.of(context).showSnackBar(
                            const SnackBar(
                              content: Text('Location not available. Check simulator location settings.'),
                            ),
                          );
                          return;
                        }
                        widget.onFiltersChanged(
                          filters.copyWith(nearMeOnly: v),
                        );
                      },
                    ),
                  ),
                ],
              ),
            ),
          ),
          // Active filter chips summary
          if (filters.distanceRange != null ||
              filters.surface != null ||
              filters.maxElevation != null)
            Padding(
              padding: const EdgeInsets.symmetric(horizontal: 16, vertical: 4),
              child: SingleChildScrollView(
                scrollDirection: Axis.horizontal,
                child: Row(
                  children: [
                    if (filters.distanceRange != null)
                      Padding(
                        padding: const EdgeInsets.only(right: 8),
                        child: Chip(
                          label: Text('Distance: ${filters.distanceRange}km'),
                          onDeleted: () => widget.onFiltersChanged(
                            FilterState(
                              distanceRange: null,
                              timeFilter: filters.timeFilter,
                              nearMeOnly: filters.nearMeOnly,
                              surface: filters.surface,
                              maxElevation: filters.maxElevation,
                            ),
                          ),
                        ),
                      ),
                    if (filters.surface != null)
                      Padding(
                        padding: const EdgeInsets.only(right: 8),
                        child: Chip(
                          label: Text('Surface: ${filters.surface}'),
                          onDeleted: () => widget.onFiltersChanged(
                            FilterState(
                              distanceRange: filters.distanceRange,
                              timeFilter: filters.timeFilter,
                              nearMeOnly: filters.nearMeOnly,
                              surface: null,
                              maxElevation: filters.maxElevation,
                            ),
                          ),
                        ),
                      ),
                    if (filters.maxElevation != null)
                      Padding(
                        padding: const EdgeInsets.only(right: 8),
                        child: Chip(
                          label: Text('Max elev: ${filters.maxElevation!.toStringAsFixed(0)}m'),
                          onDeleted: () => widget.onFiltersChanged(
                            FilterState(
                              distanceRange: filters.distanceRange,
                              timeFilter: filters.timeFilter,
                              nearMeOnly: filters.nearMeOnly,
                              surface: filters.surface,
                              maxElevation: null,
                            ),
                          ),
                        ),
                      ),
                  ],
                ),
              ),
            ),
          // Windows grouped by day
          for (final day in days) ...[
            Padding(
              padding: const EdgeInsets.fromLTRB(16, 16, 16, 4),
              child: Text(
                day,
                style: const TextStyle(
                  fontWeight: FontWeight.bold,
                  fontSize: 16,
                ),
              ),
            ),
            ...byDay[day]!.map((w) {
              final route = _findRoute(w.routeId);
              return RouteCard(
                route: route ?? RouteSummary(
                  routeId: w.routeId,
                  routeName: w.routeName ?? w.routeId,
                  source: 'unknown',
                  distanceKm: 0,
                  typeLabel: '',
                  surfaceClass: '',
                ),
                window: w,
                distanceFromUserKm: _distanceFromUser(w),
                onTap: () => Navigator.push(
                  context,
                  MaterialPageRoute(
                    builder: (_) => RouteDetailScreen(
                      window: w,
                      route: route,
                    ),
                  ),
                ),
              );
            }),
          ],
        ],
      ),
    );
  }
}
