// Routes screen — all routes with best upcoming window.

import 'package:material_ui/material_ui.dart';
import 'package:geolocator/geolocator.dart';
import '../models.dart';
import '../widgets/route_card.dart';
import 'route_detail_screen.dart';

class RoutesScreen extends StatefulWidget {
  final List<RouteSummary> routes;
  final Position? userPosition;
  final FilterState filters;
  final ValueChanged<FilterState> onFiltersChanged;
  final VoidCallback onOpenFilterSheet;

  const RoutesScreen({
    super.key,
    required this.routes,
    this.userPosition,
    required this.filters,
    required this.onFiltersChanged,
    required this.onOpenFilterSheet,
  });

  @override
  State<RoutesScreen> createState() => _RoutesScreenState();
}

class _RoutesScreenState extends State<RoutesScreen> {
  List<RouteSummary> _applyFilter(List<RouteSummary> routes) {
    final pos = widget.userPosition;
    final filters = widget.filters;
    var filtered = routes;

    // Near me filter
    if (filters.nearMeOnly && pos != null) {
      filtered = filtered.where((r) =>
        r.distanceFrom(pos.latitude, pos.longitude) != null &&
        r.distanceFrom(pos.latitude, pos.longitude)! <= 200
      ).toList();
      filtered.sort((a, b) =>
        a.distanceFrom(pos.latitude, pos.longitude)!.compareTo(
          b.distanceFrom(pos.latitude, pos.longitude)!));
    }

    // Distance range filter
    if (filters.distanceRange != null) {
      switch (filters.distanceRange) {
        case '<50':
          filtered = filtered.where((r) => r.distanceKm < 50).toList();
          break;
        case '50-100':
          filtered = filtered.where((r) => r.distanceKm >= 50 && r.distanceKm < 100).toList();
          break;
        case '100-150':
          filtered = filtered.where((r) => r.distanceKm >= 100 && r.distanceKm < 150).toList();
          break;
        case '>150':
          filtered = filtered.where((r) => r.distanceKm >= 150).toList();
          break;
      }
    }

    // Surface filter
    if (filters.surface != null) {
      filtered = filtered.where((r) => r.surfaceClass == filters.surface).toList();
    }

    // Max elevation filter
    if (filters.maxElevation != null) {
      filtered = filtered.where((r) =>
        r.elevationGain == null || r.elevationGain! <= filters.maxElevation!
      ).toList();
    }

    return filtered;
  }

  @override
  Widget build(BuildContext context) {
    final filtered = _applyFilter(widget.routes);
    final pos = widget.userPosition;

    if (filtered.isEmpty) {
      return const Center(child: Text('No routes found'));
    }
    return Column(
      children: [
        // Active filter chips summary
        if (widget.filters.distanceRange != null ||
            widget.filters.surface != null ||
            widget.filters.maxElevation != null ||
            widget.filters.nearMeOnly)
          Padding(
            padding: const EdgeInsets.symmetric(horizontal: 16, vertical: 4),
            child: SingleChildScrollView(
              scrollDirection: Axis.horizontal,
              child: Row(
                children: [
                  if (widget.filters.distanceRange != null)
                    Padding(
                      padding: const EdgeInsets.only(right: 8),
                      child: Chip(
                        label: Text('Distance: ${widget.filters.distanceRange}km'),
                        onDeleted: () => widget.onFiltersChanged(
                          widget.filters.copyWith(distanceRange: null),
                        ),
                      ),
                    ),
                  if (widget.filters.surface != null)
                    Padding(
                      padding: const EdgeInsets.only(right: 8),
                      child: Chip(
                        label: Text('Surface: ${widget.filters.surface}'),
                        onDeleted: () => widget.onFiltersChanged(
                          widget.filters.copyWith(surface: null),
                        ),
                      ),
                    ),
                  if (widget.filters.maxElevation != null)
                    Padding(
                      padding: const EdgeInsets.only(right: 8),
                      child: Chip(
                        label: Text('Max elev: ${widget.filters.maxElevation!.toStringAsFixed(0)}m'),
                        onDeleted: () => widget.onFiltersChanged(
                          widget.filters.copyWith(maxElevation: null),
                        ),
                      ),
                    ),
                  if (widget.filters.nearMeOnly)
                    Padding(
                      padding: const EdgeInsets.only(right: 8),
                      child: Chip(
                        label: const Text('Near me'),
                        onDeleted: () => widget.onFiltersChanged(
                          widget.filters.copyWith(nearMeOnly: false),
                        ),
                      ),
                    ),
                ],
              ),
            ),
          ),
        Expanded(
          child: ListView.builder(
            itemCount: filtered.length,
            itemBuilder: (context, i) {
              final r = filtered[i];
              final distFromUser = pos != null
                  ? r.distanceFrom(pos.latitude, pos.longitude)
                  : null;
              return RouteCard(
                route: r,
                window: r.bestWindow,
                distanceFromUserKm: distFromUser,
                onTap: () => Navigator.push(
                  context,
                  MaterialPageRoute(
                    builder: (_) => RouteDetailScreen(window: r.bestWindow, route: r),
                  ),
                ),
              );
            },
          ),
        ),
      ],
    );
  }
}
