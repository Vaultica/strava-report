// Preview of all weather condition styles for the hero card.
// Shows each condition type as a small gradient card.

import 'package:material_ui/material_ui.dart';

class WeatherConditionsPreview extends StatelessWidget {
  const WeatherConditionsPreview({super.key});

  @override
  Widget build(BuildContext context) {
    final conditions = [
      _PreviewCondition('Sunny', Icons.wb_sunny, [Color(0xFF4A90D9), Color(0xFF7BB8E8)]),
      _PreviewCondition('Cloudy', Icons.cloud, [Color(0xFF78909C), Color(0xFFB0BEC5)]),
      _PreviewCondition('Rain', Icons.grain, [Color(0xFF1565C0), Color(0xFF42A5F5)]),
      _PreviewCondition('Snow', Icons.ac_unit, [Color(0xFF546E7A), Color(0xFF90A4AE)]),
      _PreviewCondition('Wind', Icons.air, [Color(0xFF00695C), Color(0xFF4DB6AC)]),
    ];

    return SizedBox(
      height: 80,
      child: ListView.builder(
        scrollDirection: Axis.horizontal,
        padding: const EdgeInsets.symmetric(horizontal: 16),
        itemCount: conditions.length,
        itemBuilder: (context, index) {
          final c = conditions[index];
          return Padding(
            padding: const EdgeInsets.only(right: 8),
            child: Container(
              width: 100,
              decoration: BoxDecoration(
                gradient: LinearGradient(
                  begin: Alignment.topLeft,
                  end: Alignment.bottomRight,
                  colors: c.gradient,
                ),
                borderRadius: BorderRadius.circular(12),
              ),
              child: Column(
                mainAxisAlignment: MainAxisAlignment.center,
                children: [
                  Icon(c.icon, color: Colors.white, size: 28),
                  const SizedBox(height: 4),
                  Text(
                    c.label,
                    style: const TextStyle(
                      color: Colors.white,
                      fontSize: 11,
                      fontWeight: FontWeight.w500,
                    ),
                  ),
                ],
              ),
            ),
          );
        },
      ),
    );
  }
}

class _PreviewCondition {
  final String label;
  final IconData icon;
  final List<Color> gradient;
  const _PreviewCondition(this.label, this.icon, this.gradient);
}
