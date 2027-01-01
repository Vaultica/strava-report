// RideCast logo — two chevrons in Flutter brand colors (from app_icon.png).

import 'package:material_ui/material_ui.dart';

class RideCastLogo extends StatelessWidget {
  final double size;

  const RideCastLogo({super.key, this.size = 32});

  @override
  Widget build(BuildContext context) {
    return SizedBox(
      width: size,
      height: size,
      child: Image.asset(
        'assets/icons/app_icon.png',
        width: size,
        height: size,
        fit: BoxFit.contain,
      ),
    );
  }
}
