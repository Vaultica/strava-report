// Branded logo widget — three W's in a circular arrangement.

import 'package:material_ui/material_ui.dart';

class WWWLogo extends StatelessWidget {
  final double size;

  const WWWLogo({super.key, this.size = 32});

  @override
  Widget build(BuildContext context) {
    return SizedBox(
      width: size,
      height: size,
      child: Stack(
        alignment: Alignment.center,
        children: [
          // Outer circle
          Container(
            width: size,
            height: size,
            decoration: BoxDecoration(
              color: Colors.blue.withValues(alpha: 0.1),
              shape: BoxShape.circle,
              border: Border.all(color: Colors.blue, width: 2),
            ),
          ),
          // Three W's arranged in a triangle
          ...List.generate(3, (i) {
            final radius = size * 0.28;
            final x = radius * (i == 0 ? 0 : (i == 1 ? -1 : 1)) * 0.866;
            final y = radius * (i == 0 ? -1 : 0.5);
            return Positioned(
              left: (size / 2) + x - size * 0.15,
              top: (size / 2) + y - size * 0.15,
              child: Text(
                'W',
                style: TextStyle(
                  fontSize: size * 0.3,
                  fontWeight: FontWeight.bold,
                  color: Colors.blue,
                ),
              ),
            );
          }),
        ],
      ),
    );
  }
}
