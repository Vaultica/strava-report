// RideCast logo options — circular designs.

import 'package:material_ui/material_ui.dart';

/// Style variants for the RideCast logo.
enum LogoStyle { monogram, bike, cloudSun, speed }

class RideCastLogo extends StatelessWidget {
  final LogoStyle style;
  final double size;

  const RideCastLogo({
    super.key,
    this.style = LogoStyle.monogram,
    this.size = 32,
  });

  @override
  Widget build(BuildContext context) {
    return Container(
      width: size,
      height: size,
      decoration: BoxDecoration(
        color: Colors.blue.withValues(alpha: 0.1),
        shape: BoxShape.circle,
        border: Border.all(color: Colors.blue, width: 2),
      ),
      child: Center(child: _buildContent()),
    );
  }

  Widget _buildContent() {
    switch (style) {
      case LogoStyle.monogram:
        return Text(
          'RC',
          style: TextStyle(
            fontSize: size * 0.38,
            fontWeight: FontWeight.bold,
            color: Colors.blue,
            letterSpacing: -1,
          ),
        );
      case LogoStyle.bike:
        return Icon(
          Icons.directions_bike,
          size: size * 0.55,
          color: Colors.blue,
        );
      case LogoStyle.cloudSun:
        return Stack(
          alignment: Alignment.center,
          children: [
            Icon(Icons.wb_sunny, size: size * 0.4, color: Colors.amber),
            Positioned(
              bottom: size * 0.1,
              child: Icon(Icons.cloud, size: size * 0.35, color: Colors.blueGrey),
            ),
          ],
        );
      case LogoStyle.speed:
        return Row(
          mainAxisSize: MainAxisSize.min,
          children: [
            Text(
              'R',
              style: TextStyle(
                fontSize: size * 0.45,
                fontWeight: FontWeight.bold,
                color: Colors.blue,
              ),
            ),
            Column(
              mainAxisSize: MainAxisSize.min,
              children: List.generate(3, (i) => Container(
                width: size * 0.15,
                height: 2,
                margin: const EdgeInsets.symmetric(vertical: 1),
                color: Colors.blue.withValues(alpha: 0.6 - i * 0.15),
              )),
            ),
          ],
        );
    }
  }
}
