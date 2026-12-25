// RideCast logo — circular badge with R and triangular sunburst rays.

import 'package:material_ui/material_ui.dart';

class RideCastLogo extends StatelessWidget {
  final double size;

  const RideCastLogo({super.key, this.size = 32});

  @override
  Widget build(BuildContext context) {
    // Rays extend beyond the circle; container must be large enough.
    final circleSize = size;
    final rayLength = size * 0.18;
    final rayWidth = size * 0.08;
    final containerSize = circleSize + rayLength * 2 + 4;
    final rayDistance = circleSize / 2 + rayLength / 2 + 2;

    return SizedBox(
      width: containerSize,
      height: containerSize,
      child: Stack(
        alignment: Alignment.center,
        children: [
          // Triangular rays pointing outward
          ...List.generate(12, (i) {
            final angle = i * 30.0;
            return Transform.rotate(
              angle: angle * (3.14159265 / 180),
              child: Transform.translate(
                offset: Offset(0, -rayDistance),
                child: CustomPaint(
                  size: Size(rayWidth, rayLength),
                  painter: _TrianglePainter(color: Colors.amber[700]!),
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

class _TrianglePainter extends CustomPainter {
  final Color color;
  _TrianglePainter({required this.color});

  @override
  void paint(Canvas canvas, Size size) {
    final paint = Paint()..color = color;
    final path = Path();
    // Triangle pointing up (will be rotated into place)
    path.moveTo(size.width / 2, 0); // top center (tip)
    path.lineTo(0, size.height); // bottom left
    path.lineTo(size.width, size.height); // bottom right
    path.close();
    canvas.drawPath(path, paint);
  }

  @override
  bool shouldRepaint(covariant CustomPainter oldDelegate) => false;
}
