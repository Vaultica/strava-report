// Routes screen — all routes with best upcoming window.

import 'package:material_ui/material_ui.dart';
import 'package:geolocator/geolocator.dart';
import '../models.dart';
import '../widgets/score_badge.dart';
import 'route_detail_screen.dart';

class RoutesScreen extends StatefulWidget {
  final List<RouteSummary> routes;
  final Position? userPosition;

  const RoutesScreen({super.key, required this.routes, this.userPosition});

  @override
  State<RoutesScreen> createState() => _RoutesScreenState();
}

class _RoutesScreenState extends State<RoutesScreen> {
  String _distanceFilter = 'any'; // any, <50, 50-100, 100-150, >150
  bool _nearMeOnly = false;

  static const _filters = [
    (id: 'any', label: 'Any'),
    (id: '<50', label: '<50km'),
    (id: '50-100', label: '50-100km'),
    (id: '100-150', label: '100-150km'),
    (id: '>150', label: '>150km'),
  ];

  List<RouteSummary> _applyFilter(List<RouteSummary> routes) {
    final pos = widget.userPosition;
    var filtered = routes;
    if (_nearMeOnly && pos != null) {
      filtered = routes.where((r) => r.distanceFrom(pos.latitude, pos.longitude) != null).toList();
      filtered.sort((a, b) =>
        a.distanceFrom(pos.latitude, pos.longitude)!.compareTo(
          b.distanceFrom(pos.latitude, pos.longitude)!));
    }
    switch (_distanceFilter) {
      case '<50':
        return filtered.where((r) => r.distanceKm < 50).toList();
      case '50-100':
        return filtered.where((r) => r.distanceKm >= 50 && r.distanceKm < 100).toList();
      case '100-150':
        return filtered.where((r) => r.distanceKm >= 100 && r.distanceKm < 150).toList();
      case '>150':
        return filtered.where((r) => r.distanceKm >= 150).toList();
      default:
        return filtered;
    }
  }

  String _subtitle(RouteSummary r) {
    final pos = widget.userPosition;
    final distFromUser = pos != null ? r.distanceFrom(pos.latitude, pos.longitude) : null;
    final distStr = distFromUser != null
        ? ' · ${distFromUser.toStringAsFixed(0)}km away'
        : '';
    return '${r.distanceKm.toStringAsFixed(0)} km · ${r.typeLabel} · ${r.surfaceClass}'
        '${r.bestWindow != null ? " · Best: ${r.bestWindow!.day} ${r.bestWindow!.timeRange}" : ""}'
        '$distStr';
  }

  Widget _sourceBadge(String source) {
    final color = switch (source) {
      'strava' => const Color(0xFFFC4C02),
      'komoot' => const Color(0xFF5B9BD5),
      'rwgps' => const Color(0xFF2E7D32),
      _ => Colors.grey,
    };
    return CircleAvatar(
      radius: 16,
      backgroundColor: color.withValues(alpha: 0.15),
      child: Text(
        source[0].toUpperCase(),
        style: TextStyle(color: color, fontWeight: FontWeight.bold, fontSize: 14),
      ),
    );
  }

  @override
  Widget build(BuildContext context) {
    final filtered = _applyFilter(widget.routes);

    if (filtered.isEmpty) {
      return const Center(child: Text('No routes found'));
    }
    return Column(
      children: [
        // Near me toggle
        if (widget.userPosition != null)
          Padding(
            padding: const EdgeInsets.symmetric(horizontal: 16, vertical: 4),
            child: Row(
              children: [
                const Text('Near me only'),
                Switch(
                  value: _nearMeOnly,
                  onChanged: (v) => setState(() => _nearMeOnly = v),
                ),
              ],
            ),
          ),
        // Distance filter chips
        Padding(
          padding: const EdgeInsets.symmetric(horizontal: 16, vertical: 8),
          child: SingleChildScrollView(
            scrollDirection: Axis.horizontal,
            child: Row(
              children: _filters.map((f) {
                final selected = _distanceFilter == f.id;
                return Padding(
                  padding: const EdgeInsets.only(right: 8),
                  child: FilterChip(
                    label: Text(f.label),
                    selected: selected,
                    onSelected: (_) => setState(() => _distanceFilter = f.id),
                  ),
                );
              }).toList(),
            ),
          ),
        ),
        Expanded(
          child: ListView.builder(
            itemCount: filtered.length,
            itemBuilder: (context, i) {
              final r = filtered[i];
              final w = r.bestWindow;
              return Card(
                margin: const EdgeInsets.symmetric(horizontal: 16, vertical: 6),
                child: ListTile(
                  leading: _sourceBadge(r.source),
                  title: Text(r.routeName),
                  subtitle: Text(_subtitle(r)),
                  trailing: w != null
                      ? ScoreBadge(score: w.score, size: 40)
                      : const Icon(Icons.chevron_right, color: Colors.grey),
                  onTap: () => Navigator.push(
                    context,
                    MaterialPageRoute(
                      builder: (_) => RouteDetailScreen(window: w, route: r),
                    ),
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
