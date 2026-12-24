// Home screen — "This Week": hero card + window cards grouped by day.

import 'package:material_ui/material_ui.dart';
import 'package:geolocator/geolocator.dart';
import '../models.dart';
import '../widgets/route_card.dart';
import 'route_detail_screen.dart';

class HomeScreen extends StatefulWidget {
  final List<WeatherWindow> windows;
  final List<RouteSummary> routes;
  final Position? userPosition;
  final bool isMock;
  final VoidCallback onToggleMock;
  final Future<void> Function() onRefresh;

  const HomeScreen({
    super.key,
    required this.windows,
    required this.routes,
    this.userPosition,
    required this.isMock,
    required this.onToggleMock,
    required this.onRefresh,
  });

  @override
  State<HomeScreen> createState() => _HomeScreenState();
}

class _HomeScreenState extends State<HomeScreen> {
  String _timeFilter = 'now'; // now, +2h, +6h, tomorrow, date
  DateTime? _pickedDate;
  bool _nearMeOnly = false;

  List<WeatherWindow> _filterWindows() {
    final now = DateTime.now();
    final pos = widget.userPosition;
    return widget.windows.where((w) {
      // Time filter
      bool timeMatch;
      switch (_timeFilter) {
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

      // Near me filter
      if (_nearMeOnly && pos != null) {
        final route = _findRoute(w.routeId);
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
        _timeFilter = 'date';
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

  @override
  Widget build(BuildContext context) {
    final windows = _filterWindows();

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

    // Best window of the week (highest score)
    final best = windows.reduce((a, b) => a.score > b.score ? a : b);

    return RefreshIndicator(
      onRefresh: widget.onRefresh,
      child: ListView(
        children: [
          // Hero card
          Card(
            margin: const EdgeInsets.all(16),
            color: Colors.green.withValues(alpha: 0.1),
            child: InkWell(
              borderRadius: BorderRadius.circular(12),
              onTap: () => Navigator.push(
                context,
                MaterialPageRoute(
                  builder: (_) => RouteDetailScreen(
                    window: best,
                    route: _findRoute(best.routeId),
                  ),
                ),
              ),
              child: Padding(
                padding: const EdgeInsets.all(20),
                child: Column(
                  crossAxisAlignment: CrossAxisAlignment.start,
                  children: [
                    const Text(
                      'Best window this week',
                      style: TextStyle(fontSize: 14, color: Colors.grey),
                    ),
                    const SizedBox(height: 8),
                    Text(
                      best.routeName ?? best.routeId,
                      style: const TextStyle(
                        fontSize: 22,
                        fontWeight: FontWeight.bold,
                      ),
                    ),
                    const SizedBox(height: 4),
                    Text(
                      '${best.day} · ${best.timeRange} · Score ${best.score.toStringAsFixed(1)}',
                      style: TextStyle(color: Colors.grey[700]),
                    ),
                    const SizedBox(height: 8),
                    Text(
                      best.flags.isEmpty
                          ? 'Good conditions'
                          : best.flags.join(' · '),
                      style: const TextStyle(fontSize: 13),
                    ),
                  ],
                ),
              ),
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
                    final selected = _timeFilter == f;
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
                        onSelected: (_) => setState(() => _timeFilter = f),
                      ),
                    );
                  }),
                  Padding(
                    padding: const EdgeInsets.only(right: 8),
                    child: FilterChip(
                      label: Text(_pickedDate != null
                          ? '${_pickedDate!.day}/${_pickedDate!.month}'
                          : 'Pick date'),
                      selected: _timeFilter == 'date',
                      onSelected: (_) => _pickDate(),
                    ),
                  ),
                  Padding(
                    padding: const EdgeInsets.only(left: 8),
                    child: FilterChip(
                      label: const Text('Near me'),
                      selected: _nearMeOnly,
                      onSelected: (v) {
                        if (widget.userPosition == null && v) {
                          ScaffoldMessenger.of(context).showSnackBar(
                            const SnackBar(
                              content: Text('Location not available. Check simulator location settings.'),
                            ),
                          );
                          return;
                        }
                        setState(() => _nearMeOnly = v);
                      },
                    ),
                  ),
                ],
              ),
            ),
          ),
          // Mock toggle
          Padding(
            padding: const EdgeInsets.symmetric(horizontal: 16),
            child: Row(
              children: [
                const Text('Mock data'),
                Switch(value: widget.isMock, onChanged: (_) => widget.onToggleMock()),
              ],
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
