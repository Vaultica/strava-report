// RideCast logo — circular badge with R and radial tick marks (like ☀️).

import 'package:material_ui/material_ui.dart';

class RideCastLogo extends StatelessWidget {
  final double size;

  const RideCastLogo({super.key, this.size = 32});

  @override
  Widget build(BuildContext context) {
    final circleSize = size;
    final tickLength = size * 0.16;
    final tickWidth = size * 0.06;
    final containerSize = circleSize + tickLength * 2 + 4;
    final tickDistance = circleSize / 2 + tickLength / 2 + 2;

    return SizedBox(
      width: containerSize,
      height: containerSize,
      child: Stack(
        alignment: Alignment.center,
        children: [
          // Radial tick marks (rectangles) pointing outward — blue
          ...List.generate(12, (i) {
            final angle = i * 30.0;
            return Transform.rotate(
              angle: angle * (3.14159265 / 180),
              child: Transform.translate(
                offset: Offset(0, -tickDistance),
                child: Container(
                  width: tickWidth,
                  height: tickLength,
                  decoration: BoxDecoration(
                    color: Colors.blue,
                    borderRadius: BorderRadius.circular(tickWidth / 2),
                  ),
                ),
              ),
            );
          }),
          // Circle badge with R
          Container(
            width: circleSize,
            height: circleSize,
            decoration: BoxDecoration(
              color: Colors.blue.withValues(alpha: 0.08),
              shape: BoxShape.circle,
              border: Border.all(color: Colors.blue, width: 2),
            ),
            child: Center(
              child: Text(
                'R',
                style: TextStyle(
                  fontFamily: 'Quicksand',
                  fontSize: size * 0.5,
                  fontWeight: FontWeight.w700,
                  color: Colors.blue,
                  height: 1,
                ),
              ),
            ),
          ),
        ],
      ),
    );
  }
}
