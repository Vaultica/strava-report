// Reusable weather window card.

import 'package:material_ui/material_ui.dart';
import '../models.dart';
import 'score_badge.dart';

class WindowCard extends StatelessWidget {
  final WeatherWindow window;
  final double? distanceKm;
  final VoidCallback? onTap;

  const WindowCard({super.key, required this.window, this.distanceKm, this.onTap});

  @override
  Widget build(BuildContext context) {
    return Card(
      margin: const EdgeInsets.symmetric(horizontal: 16, vertical: 6),
      child: InkWell(
        onTap: onTap,
        borderRadius: BorderRadius.circular(12),
        child: Padding(
          padding: const EdgeInsets.all(16),
          child: Row(
            children: [
              ScoreBadge(score: window.score),
              const SizedBox(width: 16),
              Expanded(
                child: Column(
                  crossAxisAlignment: CrossAxisAlignment.start,
                  children: [
                    Text(
                      window.routeName ?? window.routeId,
                      style: const TextStyle(
                        fontWeight: FontWeight.bold,
                        fontSize: 16,
                      ),
                    ),
                    const SizedBox(height: 4),
                    Text(
                      '${window.day} · ${window.timeRange}'
                      '${distanceKm != null ? " · ${distanceKm!.toStringAsFixed(0)}km away" : ""}',
                      style: TextStyle(color: Colors.grey[600]),
                    ),
                    if (window.flags.isNotEmpty) ...[
                      const SizedBox(height: 8),
                      Wrap(
                        spacing: 4,
                        children: window.flags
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
              const Icon(Icons.chevron_right),
            ],
          ),
        ),
      ),
    );
  }
}
