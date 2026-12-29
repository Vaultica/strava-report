// Home screen — "This Week": hero card + window cards grouped by day.

import 'package:material_ui/material_ui.dart';
import 'package:geolocator/geolocator.dart';
import '../models.dart';
import '../widgets/route_card.dart';
import '../widgets/weather_hero_display.dart';
import 'route_detail_screen.dart';

// Before the 9am default start, anchor time chips to 09:00 UTC (slot hours
// are UTC) so 'now' shows the first rideable slot instead of nothing (#90).
DateTime anchorToStartHour(DateTime now, int startHour) {
  final utc = now.toUtc();
  return utc.hour < startHour
      ? DateTime.utc(utc.year, utc.month, utc.day, startHour)
      : now;
}

/// Hero carousel composition (#93): pinned bookmark windows first (caller
/// sorts them by preferred start), then highest-scoring filtered windows,
/// excluding routes already pinned. Returns at most [max] windows.
List<WeatherWindow> composeHeroWindows(
  List<WeatherWindow> filtered,
  List<WeatherWindow> pinned, {
  int max = 3,
}) {
  final pinnedIds = pinned.map((w) => w.routeId).toSet();
  final rest = [...filtered]..sort((a, b) => b.score.compareTo(a.score));
  return [...pinned, ...rest.where((w) => !pinnedIds.contains(w.routeId))]
      .take(max)
      .toList();
}

class HomeScreen extends StatefulWidget {
  final List<WeatherWindow> windows;
  final List<RouteSummary> routes;
  final Position? userPosition;
  final FilterState filters;
  final DateTime? lastUpdated;
  final List<Bookmark> bookmarks;
  final List<WeatherWindow> pinnedWindows;
  final ValueChanged<FilterState> onFiltersChanged;
  final VoidCallback onOpenFilterSheet;
  final Future<void> Function() onRefresh;
  final VoidCallback onBookmarksChanged;

  const HomeScreen({
    super.key,
    required this.windows,
    required this.routes,
    this.userPosition,
    required this.filters,
    this.lastUpdated,
    required this.bookmarks,
    required this.pinnedWindows,
    required this.onFiltersChanged,
    required this.onOpenFilterSheet,
    required this.onRefresh,
    required this.onBookmarksChanged,
  });

  @override
  State<HomeScreen> createState() => _HomeScreenState();
}

class _HomeScreenState extends State<HomeScreen> {
  DateTime? _pickedDate;
  int _currentPage = 0;

  // Default cycling start time — hide slots before 9am
  static const int _defaultStartHour = 9;

  // Near-me radius in km
  static const double _nearMeRadiusKm = 50;

  String _timeAgo(DateTime dt) {
    final diff = DateTime.now().difference(dt);
    if (diff.inMinutes < 1) return 'just now';
    if (diff.inMinutes < 60) return '${diff.inMinutes}m ago';
    if (diff.inHours < 24) return '${diff.inHours}h ago';
    return '${diff.inDays}d ago';
  }

  List<WeatherWindow> _filterWindows() {
    final now = DateTime.now();
    final chipNow = anchorToStartHour(now, _defaultStartHour);
    final pos = widget.userPosition;
    final filters = widget.filters;
    final matching = widget.windows.where((w) {
      // Hide early morning slots (before 9am default start)
      if (w.slotStart.hour < _defaultStartHour) return false;

      // Time filter
      bool timeMatch;
      switch (filters.timeFilter) {
        case 'now':
          // Active now or starting within the next hour
          final nextHour = chipNow.add(const Duration(hours: 1));
          timeMatch = w.slotStart.isBefore(nextHour) && w.slotEnd.isAfter(chipNow);
          break;
        case '+2h':
          final target = chipNow.add(const Duration(hours: 2));
          timeMatch = w.slotStart.isBefore(target) && w.slotEnd.isAfter(chipNow);
          break;
        case '+6h':
          final target = chipNow.add(const Duration(hours: 6));
          timeMatch = w.slotStart.isBefore(target) && w.slotEnd.isAfter(chipNow);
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
        // Surface (case-insensitive: display labels are capitalized)
        if (filters.surface != null &&
            route.surfaceClass.toLowerCase() != filters.surface!.toLowerCase()) {
          return false;
        }
        // Max elevation
        if (filters.maxElevation != null &&
            route.elevationGain != null &&
            route.elevationGain! > filters.maxElevation!) {
          return false;
        }
      }

      // Near me filter — show routes with unknown distance (missing coords, issue #69)
      if (filters.nearMeOnly && pos != null) {
        if (route == null) return false;
        final dist = route.distanceFrom(pos.latitude, pos.longitude);
        if (dist != null && dist > _nearMeRadiusKm) return false;
      }
      return true;
    }).toList();

    // Dedupe: one card per route, keep highest-scoring matching window
    final bestByRoute = <String, WeatherWindow>{};
    for (final w in matching) {
      final existing = bestByRoute[w.routeId];
      if (existing == null || w.score > existing.score) {
        bestByRoute[w.routeId] = w;
      }
    }
    return bestByRoute.values.toList();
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

  @override
  Widget build(BuildContext context) {
    final windows = _filterWindows();
    final filters = widget.filters;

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

    // Hero carousel (#93): bookmarked rides pinned first — forecast for their
    // preferred start — then top-scoring windows fill the remaining slots.
    // Expired pins (preferred start passed) stay stored but are not pinned.
    final now = DateTime.now();
    final activeBookmarks = widget.bookmarks
        .where((b) => b.preferredStart.isAfter(now))
        .toList()
      ..sort((a, b) => a.preferredStart.compareTo(b.preferredStart));
    final pinned = <WeatherWindow>[];
    for (final b in activeBookmarks) {
      for (final w in widget.pinnedWindows) {
        if (w.routeId == b.routeId) {
          pinned.add(w);
          break;
        }
      }
    }
    final bookmarkByRoute = {for (final b in activeBookmarks) b.routeId: b};
    final top3 = composeHeroWindows(windows, pinned);

    return RefreshIndicator(
      onRefresh: widget.onRefresh,
      child: ListView(
        children: [
          // Hero carousel — top 3 routes
          if (top3.isNotEmpty)
            SizedBox(
              height: 230,
              child: PageView.builder(
                itemCount: top3.length,
                onPageChanged: (index) => setState(() => _currentPage = index),
                itemBuilder: (context, index) {
                  final w = top3[index];
                  final route = _findRoute(w.routeId);
                  final bookmark = bookmarkByRoute[w.routeId];
                  return Padding(
                    padding: const EdgeInsets.symmetric(horizontal: 16, vertical: 8),
                    child: InkWell(
                      borderRadius: BorderRadius.circular(16),
                      onTap: () => Navigator.push(
                        context,
                        MaterialPageRoute(
                          builder: (_) => RouteDetailScreen(
                            window: w,
                            route: route,
                          ),
                        ),
                      ).then((_) => widget.onBookmarksChanged()),
                      child: WeatherHeroDisplay(
                        window: w,
                        route: route,
                        pinnedLabel:
                            bookmark != null ? bookmarkLabel(bookmark.preferredStart) : null,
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
                      color: index == _currentPage ? Colors.blue : Colors.grey[300],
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
          if (days.isEmpty && top3.isEmpty)
            const Padding(
              padding: EdgeInsets.all(32),
              child: Center(child: Text('No windows found')),
            ),
          // Forecast vintage label
          if (widget.lastUpdated != null && days.isNotEmpty)
            Padding(
              padding: const EdgeInsets.symmetric(horizontal: 16, vertical: 4),
              child: Text(
                'Forecasts updated ${_timeAgo(widget.lastUpdated!)}',
                style: TextStyle(fontSize: 11, color: Colors.grey[500]),
              ),
            ),
          // Windows grouped by day
          for (final day in days) ...[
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
                ).then((_) => widget.onBookmarksChanged()),
              );
            }),
          ],
        ],
      ),
    );
  }
}
