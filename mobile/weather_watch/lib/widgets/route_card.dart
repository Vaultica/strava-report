// Standardised route card — used on both This Week and Routes screens.
// Redesigned (#79): static mini-map left, compact single-line stats,
// flags inline with time, larger score badge.

import 'package:material_ui/material_ui.dart';
import '../models.dart';
import 'route_mini_map.dart';
import 'score_badge.dart';
import 'source_icon.dart';

class RouteCard extends StatelessWidget {
  final RouteSummary route;
  final WeatherWindow? window;
  final double? distanceFromUserKm;
  final VoidCallback? onTap;

  const RouteCard({
    super.key,
    required this.route,
    this.window,
    this.distanceFromUserKm,
    this.onTap,
  });

  Color get _sourceColor => switch (route.source) {
        'strava' => const Color(0xFFFC4C02),
        'komoot' => const Color(0xFF5B9BD5),
        'rwgps' => const Color(0xFF2E7D32),
        _ => Colors.grey,
      };

  @override
  Widget build(BuildContext context) {
    return Card(
      margin: const EdgeInsets.symmetric(horizontal: 16, vertical: 6),
      child: InkWell(
        onTap: onTap,
        borderRadius: BorderRadius.circular(12),
        child: Padding(
          padding: const EdgeInsets.all(10),
          child: Row(
            crossAxisAlignment: CrossAxisAlignment.center,
            children: [
              RouteMiniMap(
                geometry: route.geometry,
                color: _sourceColor,
                size: 72,
              ),
              const SizedBox(width: 12),
              Expanded(
                child: Column(
                  crossAxisAlignment: CrossAxisAlignment.start,
                  mainAxisSize: MainAxisSize.min,
                  children: [
                    Row(
                      children: [
                        SourceIcon(source: route.source, radius: 10),
                        const SizedBox(width: 6),
                        Expanded(
                          child: Text(
                            route.routeName,
                            style: const TextStyle(
                              fontWeight: FontWeight.bold,
                              fontSize: 15,
                            ),
                            maxLines: 2,
                            overflow: TextOverflow.ellipsis,
                          ),
                        ),
                      ],
                    ),
                    const SizedBox(height: 4),
                    Wrap(
                      spacing: 8,
                      runSpacing: 2,
                      children: [
                        _iconLabel(Icons.route, '${route.distanceKm.toStringAsFixed(0)}km'),
                        if (route.elevationGain != null)
                          _iconLabel(Icons.terrain, '${route.elevationGain!.toStringAsFixed(0)}m'),
                        _iconLabel(Icons.layers, route.surfaceClass),
                        if (distanceFromUserKm != null)
                          _iconLabel(Icons.near_me, '${distanceFromUserKm!.toStringAsFixed(0)}km away'),
                      ],
                    ),
                    if (window != null) ...[
                      const SizedBox(height: 4),
                      Row(
                        children: [
                          Icon(Icons.schedule, size: 14, color: Colors.grey[600]),
                          const SizedBox(width: 4),
                          Expanded(
                            child: Text(
                              [_shortTime(window!), ...window!.flags].join(' · '),
                              style: TextStyle(fontSize: 12, color: Colors.grey[600]),
                              overflow: TextOverflow.ellipsis,
                            ),
                          ),
                        ],
                      ),
                    ],
                  ],
                ),
              ),
              if (window != null) ...[
                const SizedBox(width: 8),
                Padding(
                  padding: const EdgeInsets.only(top: 16),
                  child: ScoreBadge(score: window!.score, size: 56),
                ),
              ] else ...[
                const Icon(Icons.chevron_right, color: Colors.grey),
              ],
            ],
          ),
        ),
      ),
    );
  }

  Widget _iconLabel(IconData icon, String label) {
    return Row(
      mainAxisSize: MainAxisSize.min,
      children: [
        Icon(icon, size: 14, color: Colors.grey[600]),
        const SizedBox(width: 2),
        Text(label, style: TextStyle(fontSize: 12, color: Colors.grey[600])),
      ],
    );
  }

  String _shortTime(WeatherWindow w) {
    String format(int hour) {
      if (hour == 0) return '12am';
      if (hour < 12) return '$hour am';
      if (hour == 12) return '12pm';
      return '${hour - 12}pm';
    }
    return '${format(w.slotStart.hour)}–${format(w.slotEnd.hour)}';
  }
}
