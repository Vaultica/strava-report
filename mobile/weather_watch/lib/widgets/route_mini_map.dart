// Static route mini-map thumbnail for list cards (#79).
// CustomPaint polyline — no map tiles, no network, works offline.
// Shows route shape (loop vs out-and-back), start point, and direction.

import 'dart:math' as math;
import 'package:material_ui/material_ui.dart';

class RouteMiniMap extends StatelessWidget {
  final List<List<double>>? geometry;
  final Color color;
  final double size;

  const RouteMiniMap({
    super.key,
    required this.geometry,
    required this.color,
    this.size = 72,
  });

  @override
  Widget build(BuildContext context) {
    if (geometry == null || geometry!.length < 2) {
      return Container(
        width: size,
        height: size,
        decoration: BoxDecoration(
          color: Colors.grey[200],
          borderRadius: BorderRadius.circular(8),
        ),
        child: Icon(Icons.route, color: Colors.grey[400], size: size * 0.4),
      );
    }
    return ClipRRect(
      borderRadius: BorderRadius.circular(8),
      child: Container(
        width: size,
        height: size,
        color: color.withValues(alpha: 0.06),
        child: CustomPaint(
          painter: _RouteMiniMapPainter(points: geometry!, color: color),
        ),
      ),
    );
  }
}

class _RouteMiniMapPainter extends CustomPainter {
  final List<List<double>> points;
  final Color color;

  _RouteMiniMapPainter({required this.points, required this.color});

  @override
  void paint(Canvas canvas, Size size) {
    double minLat = points[0][0], maxLat = points[0][0];
    double minLon = points[0][1], maxLon = points[0][1];
    for (final p in points) {
      if (p[0] < minLat) minLat = p[0];
      if (p[0] > maxLat) maxLat = p[0];
      if (p[1] < minLon) minLon = p[1];
      if (p[1] > maxLon) maxLon = p[1];
    }

    // Longitude degrees shrink with cos(latitude) — correct the aspect ratio
    // so the route shape isn't distorted at cycling latitudes.
    final midLat = (minLat + maxLat) / 2;
    final lonScale = math.cos(midLat * math.pi / 180).clamp(0.1, 1.0).toDouble();
    final latRange = (maxLat - minLat).clamp(1e-6, double.infinity).toDouble();
    final lonRange = ((maxLon - minLon) * lonScale).clamp(1e-6, double.infinity).toDouble();

    final pad = size.width * 0.15;
    final availW = size.width - pad * 2;
    final availH = size.height - pad * 2;
    final scale = math.min(availW / lonRange, availH / latRange);

    // Center the scaled route within the available area.
    final drawnW = lonRange * scale;
    final drawnH = latRange * scale;
    final offX = pad + (availW - drawnW) / 2;
    final offY = pad + (availH - drawnH) / 2;

    Offset toOffset(List<double> p) => Offset(
          offX + (p[1] - minLon) * lonScale * scale,
          offY + drawnH - (p[0] - minLat) * scale, // invert Y: lat up = canvas up
        );

    final path = Path();
    final offsets = points.map(toOffset).toList();
    path.moveTo(offsets[0].dx, offsets[0].dy);
    for (final o in offsets.skip(1)) {
      path.lineTo(o.dx, o.dy);
    }

    canvas.drawPath(
      path,
      Paint()
        ..color = color
        ..strokeWidth = 2.5
        ..style = PaintingStyle.stroke
        ..strokeCap = StrokeCap.round
        ..strokeJoin = StrokeJoin.round,
    );

    // Start marker: filled dot with white ring.
    final start = offsets[0];
    canvas.drawCircle(start, 5, Paint()..color = Colors.white);
    canvas.drawCircle(start, 3.5, Paint()..color = color);

    // Direction arrow at the end point, pointing along the final segment.
    if (offsets.length >= 2) {
      final end = offsets.last;
      final prev = offsets[offsets.length - 2];
      final angle = math.atan2(end.dy - prev.dy, end.dx - prev.dx);
      const arrowSize = 6.0;
      final arrowPath = Path()
        ..moveTo(end.dx, end.dy)
        ..lineTo(
          end.dx - arrowSize * math.cos(angle - 0.5),
          end.dy - arrowSize * math.sin(angle - 0.5),
        )
        ..moveTo(end.dx, end.dy)
        ..lineTo(
          end.dx - arrowSize * math.cos(angle + 0.5),
          end.dy - arrowSize * math.sin(angle + 0.5),
        );
      canvas.drawPath(
        arrowPath,
        Paint()
          ..color = color
          ..strokeWidth = 2
          ..style = PaintingStyle.stroke
          ..strokeCap = StrokeCap.round,
      );
    }
  }

  @override
  bool shouldRepaint(covariant _RouteMiniMapPainter oldDelegate) =>
      oldDelegate.points != points || oldDelegate.color != color;
}
