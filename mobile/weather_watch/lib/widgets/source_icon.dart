// Source icon widget — shows brand icon or letter fallback.

import 'package:material_ui/material_ui.dart';

class SourceIcon extends StatelessWidget {
  final String source;
  final double radius;

  const SourceIcon({super.key, required this.source, this.radius = 16});

  Color get _color => switch (source) {
        'strava' => const Color(0xFFFC4C02),
        'komoot' => const Color(0xFF5B9BD5),
        'rwgps' => const Color(0xFF2E7D32),
        _ => Colors.grey,
      };

  String get _assetPath => 'assets/icons/$source.png';

  @override
  Widget build(BuildContext context) {
    return CircleAvatar(
      radius: radius,
      backgroundColor: _color.withValues(alpha: 0.15),
      child: ClipOval(
        child: Image.asset(
          _assetPath,
          width: radius * 2,
          height: radius * 2,
          errorBuilder: (context, error, stackTrace) => Text(            source[0].toUpperCase(),
            style: TextStyle(
              color: _color,
              fontWeight: FontWeight.bold,
              fontSize: radius * 0.875,
            ),
          ),
        ),
      ),
    );
  }
}
