// Standardised route card — used on both This Week and Routes screens.

import 'package:material_ui/material_ui.dart';
import '../models.dart';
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

  @override
  Widget build(BuildContext context) {
    return Card(
      margin: const EdgeInsets.symmetric(horizontal: 16, vertical: 6),
      child: InkWell(
        onTap: onTap,
        borderRadius: BorderRadius.circular(12),
        child: Padding(
          padding: const EdgeInsets.all(12),
          child: Row(
            crossAxisAlignment: CrossAxisAlignment.start,
            children: [
              SourceIcon(source: route.source),
              const SizedBox(width: 12),
              Expanded(
                child: Column(
                  crossAxisAlignment: CrossAxisAlignment.start,
                  children: [
                    Text(
                      route.routeName,
                      style: const TextStyle(
                        fontWeight: FontWeight.bold,
                        fontSize: 16,
                      ),
                    ),
                    const SizedBox(height: 4),
                    Wrap(
                      spacing: 8,
                      runSpacing: 4,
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
                          const SizedBox(width: 2),
                          Text(
                            'Best: ${_shortTime(window!) }',
                            style: TextStyle(fontSize: 12, color: Colors.grey[600]),
                          ),
                        ],
                      ),
                    ],
                    if (window != null && window!.flags.isNotEmpty) ...[
                      const SizedBox(height: 6),
                      Wrap(
                        spacing: 4,
                        children: window!.flags
                            .map((f) => Chip(
                                  label: Text(f, style: const TextStyle(fontSize: 11)),
                                  visualDensity: VisualDensity.compact,
                                  materialTapTargetSize:
                                      MaterialTapTargetSize.shrinkWrap,
                                ))
                            .toList(),
                      ),
                    ],
                  ],
                ),
              ),
              if (window != null) ...[
                const SizedBox(width: 8),
                ScoreBadge(score: window!.score, size: 40),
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
