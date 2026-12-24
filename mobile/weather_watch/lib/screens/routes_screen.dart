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
  DateTime? _pickedDate;

  bool _matchesTimeFilter(RouteSummary r) {
    final w = r.bestWindow;
    if (w == null) return true; // no window — always show
    final now = DateTime.now();
    final filters = widget.filters;
    switch (filters.timeFilter) {
      case 'now':
        return w.slotEnd.isAfter(now);
      case '+2h':
        final target = now.add(const Duration(hours: 2));
        return w.slotStart.isBefore(target) && w.slotEnd.isAfter(now);
      case '+6h':
        final target = now.add(const Duration(hours: 6));
        return w.slotStart.isBefore(target) && w.slotEnd.isAfter(now);
      case 'tomorrow':
        final tomorrow = DateTime(now.year, now.month, now.day + 1);
        final dayAfter = tomorrow.add(const Duration(days: 1));
        return !w.slotStart.isBefore(tomorrow) && w.slotStart.isBefore(dayAfter);
      case 'date':
        if (_pickedDate == null) return true;
        return w.day == '${_pickedDate!.year}-${_pickedDate!.month.toString().padLeft(2, '0')}-${_pickedDate!.day.toString().padLeft(2, '0')}';
      default:
        return true;
    }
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

  List<RouteSummary> _applyFilter(List<RouteSummary> routes) {
    final pos = widget.userPosition;
    final filters = widget.filters;
    var filtered = routes;

    // Time filter — only show routes whose best window matches
    filtered = filtered.where(_matchesTimeFilter).toList();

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
        // Time filter chips
        Padding(
          padding: const EdgeInsets.symmetric(horizontal: 16, vertical: 8),
          child: SingleChildScrollView(
            scrollDirection: Axis.horizontal,
            child: Row(
              children: [
                ...['now', '+2h', '+6h', 'tomorrow'].map((f) {
                  final selected = widget.filters.timeFilter == f;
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
                        widget.filters.copyWith(timeFilter: f),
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
                    selected: widget.filters.timeFilter == 'date',
                    onSelected: (_) => _pickDate(),
                  ),
                ),
              ],
            ),
          ),
        ),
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
