// Weather hero display — iPhone weather app style card.
// Shows gradient background, large condition icon, prominent temperature.

import 'package:material_ui/material_ui.dart';
import '../models.dart';
import 'route_mini_map.dart';

class WeatherHeroDisplay extends StatelessWidget {
  final WeatherWindow window;
  final RouteSummary? route;
  /// #93: bookmark label (e.g. 'Sat 9am') — replaces the slot time line and
  /// prefixes a star, marking the card as a pinned ride.
  final String? pinnedLabel;

  const WeatherHeroDisplay({
    super.key,
    required this.window,
    this.route,
    this.pinnedLabel,
  });

  /// Background style for a condition (#95): ~12 weathers with day/night
  /// variants for clear/partly/overcast (via window.isDay).
  (List<Color>, IconData, String) _style(HeroCondition c) {
    final night = window.isDay == 0;
    switch (c) {
      case HeroCondition.clear:
        return night
            ? ([Color(0xFF1A2350), Color(0xFF2E3A6E)], Icons.dark_mode, 'Clear night')
            : ([Color(0xFF4A90D9), Color(0xFF7BB8E8)], Icons.wb_sunny, 'Sunny');
      case HeroCondition.partly:
        return night
            ? ([Color(0xFF2A3560), Color(0xFF4A5A8A)], Icons.cloud, 'Partly cloudy')
            : ([Color(0xFF6FA8DC), Color(0xFF9BC4E8)], Icons.wb_cloudy, 'Partly cloudy');
      case HeroCondition.overcast:
        return night
            ? ([Color(0xFF37474F), Color(0xFF546E7A)], Icons.cloud, 'Overcast')
            : ([Color(0xFF78909C), Color(0xFFB0BEC5)], Icons.cloud, 'Overcast');
      case HeroCondition.fog:
        return ([Color(0xFF90A4AE), Color(0xFFCFD8DC)], Icons.foggy, 'Fog');
      case HeroCondition.drizzle:
        return ([Color(0xFF5C7C9C), Color(0xFF8FAECC)], Icons.grain, 'Drizzle');
      case HeroCondition.rain:
        return ([Color(0xFF1565C0), Color(0xFF42A5F5)], Icons.grain, 'Rain');
      case HeroCondition.heavyRain:
        return ([Color(0xFF0D3B66), Color(0xFF1565C0)], Icons.umbrella, 'Heavy rain');
      case HeroCondition.snow:
        return ([Color(0xFF8FAECC), Color(0xFFD6E4F0)], Icons.ac_unit, 'Snow');
      case HeroCondition.thunderstorm:
        return ([Color(0xFF2C3E50), Color(0xFF4A3B6B)], Icons.thunderstorm, 'Storm');
      case HeroCondition.windy:
        return ([Color(0xFF00695C), Color(0xFF4DB6AC)], Icons.air, 'Windy');
    }
  }

  @override
  Widget build(BuildContext context) {
    final condition = heroConditionFor(window);
    final (gradient, icon, label) = _style(condition);
    final temp = window.tempC;

    return Container(
      decoration: BoxDecoration(
        gradient: LinearGradient(
          begin: Alignment.topLeft,
          end: Alignment.bottomRight,
          colors: gradient,
        ),
        borderRadius: BorderRadius.circular(16),
      ),
      child: Padding(
        padding: const EdgeInsets.all(20),
        child: Row(
          crossAxisAlignment: CrossAxisAlignment.start,
          children: [
            // Left: info column
            Expanded(
              child: Column(
                crossAxisAlignment: CrossAxisAlignment.start,
                mainAxisSize: MainAxisSize.min,
                children: [
                  // Top row: temp left, condition icon + label centred in the blank space
                  Row(
                    crossAxisAlignment: CrossAxisAlignment.start,
                    children: [
                      // Temperature — large, like iPhone weather
                      if (temp != null)
                        Text(
                          '${temp.round()}°',
                          style: const TextStyle(
                            color: Colors.white,
                            fontSize: 48,
                            fontWeight: FontWeight.w200,
                            height: 1,
                          ),
                        ),
                      Expanded(
                        child: Column(
                          mainAxisSize: MainAxisSize.min,
                          children: [
                            Icon(
                              icon,
                              size: 64,
                              color: Colors.white.withValues(alpha: 0.9),
                            ),
                            const SizedBox(height: 2),
                            Text(
                              label,
                              style: const TextStyle(
                                color: Colors.white70,
                                fontSize: 14,
                                fontWeight: FontWeight.w500,
                                letterSpacing: 0.5,
                              ),
                            ),
                          ],
                        ),
                      ),
                    ],
                  ),
                  const SizedBox(height: 8),
                  // Route name
                  Text(
                    window.routeName ?? window.routeId,
                    style: const TextStyle(
                      color: Colors.white,
                      fontSize: 18,
                      fontWeight: FontWeight.w600,
                    ),
                    maxLines: 1,
                    overflow: TextOverflow.ellipsis,
                  ),
                  const SizedBox(height: 2),
                  // Date + short time + distance — or the pinned bookmark
                  // label (star + preferred start) for bookmarked rides (#93)
                  Text(
                    pinnedLabel != null
                        ? '★ $pinnedLabel'
                            '${route != null ? ' · ${route!.distanceKm.toStringAsFixed(0)}km' : ''}'
                        : '${_relativeDay(window.day)} · ${_shortTimeRange()}'
                            '${route != null ? ' · ${route!.distanceKm.toStringAsFixed(0)}km' : ''}',
                    style: const TextStyle(
                      color: Colors.white70,
                      fontSize: 13,
                    ),
                  ),
                  // Weather details row
                  const SizedBox(height: 12),
                  Wrap(
                    spacing: 12,
                    runSpacing: 4,
                    children: [
                      if (window.precipProb != null && window.precipProb! > 0)
                        _detail(Icons.water_drop, '${window.precipProb}%'),
                      if (window.windKmh != null)
                        _detail(Icons.air, '${window.windKmh!.round()} km/h'),
                      if (window.gustKmh != null && window.gustKmh! > window.windKmh!)
                        _detail(Icons.waves, 'Gusts ${window.gustKmh!.round()}'),
                    ],
                  ),
                ],
              ),
            ),
            const SizedBox(width: 16),
            // Right: route mini-map + score
            Column(
              mainAxisSize: MainAxisSize.min,
              children: [
                if (route?.geometry != null) ...[
                  RouteMiniMap(
                    geometry: route!.geometry,
                    color: Colors.white,
                    size: 96,
                  ),
                  const SizedBox(height: 12),
                ],
                _ScorePill(score: window.score),
              ],
            ),
          ],
        ),
      ),
    );
  }

  Widget _detail(IconData icon, String label) {
    return Row(
      mainAxisSize: MainAxisSize.min,
      children: [
        Icon(icon, size: 14, color: Colors.white70),
        const SizedBox(width: 3),
        Text(
          label,
          style: const TextStyle(color: Colors.white70, fontSize: 12),
        ),
      ],
    );
  }

  String _shortTimeRange() {
    String format(int hour) {
      if (hour == 0) return '12am';
      if (hour < 12) return '$hour am';
      if (hour == 12) return '12pm';
      return '${hour - 12}pm';
    }
    return '${format(window.slotStart.hour)}–${format(window.slotEnd.hour)}';
  }

  String _relativeDay(String day) {
    final now = DateTime.now();
    final today = DateTime(now.year, now.month, now.day);
    final parts = day.split('-');
    final target = DateTime(
      int.parse(parts[0]),
      int.parse(parts[1]),
      int.parse(parts[2]),
    );
    final diff = target.difference(today).inDays;
    if (diff == 0) return 'Today';
    if (diff == 1) return 'Tomorrow';
    if (diff > 1) return 'In $diff days';
    if (diff == -1) return 'Yesterday';
    return day;
  }
}

/// Hero background conditions (#95) — ~12 weathers from sunny to stormy,
/// with day/night variants for clear/partly/overcast.
enum HeroCondition {
  clear,
  partly,
  overcast,
  fog,
  drizzle,
  rain,
  heavyRain,
  snow,
  thunderstorm,
  windy,
}

/// WMO weather code → base condition (#95).
HeroCondition _conditionFromCode(int code) {
  if (code == 0) return HeroCondition.clear;
  if (code <= 2) return HeroCondition.partly;
  if (code == 3) return HeroCondition.overcast;
  if (code == 45 || code == 48) return HeroCondition.fog;
  if (code >= 51 && code <= 57) return HeroCondition.drizzle;
  if (code == 65 || code == 67 || code == 82) return HeroCondition.heavyRain;
  if ((code >= 61 && code <= 67) || (code >= 80 && code <= 81)) {
    return HeroCondition.rain;
  }
  if ((code >= 71 && code <= 77) || code == 85 || code == 86) {
    return HeroCondition.snow;
  }
  if (code >= 95) return HeroCondition.thunderstorm;
  return HeroCondition.partly;
}

/// Legacy flag/threshold classifier — fallback when weather_code is missing
/// (pre-rollout data). Mirrors the pre-#95 behaviour.
HeroCondition _fallbackCondition(WeatherWindow window) {
  final flags = window.flags.map((f) => f.toLowerCase()).toList();
  final precipProb = window.precipProb ?? 0;
  final windKmh = window.windKmh ?? 0;
  final gustKmh = window.gustKmh ?? 0;

  if (flags.any((f) => f.contains('snow') || f.contains('ice'))) {
    return HeroCondition.snow;
  } else if (flags.any((f) => f.contains('rain') || f.contains('wet')) ||
      precipProb >= 50) {
    return HeroCondition.rain;
  } else if (flags.any((f) => f.contains('gust') || f.contains('wind')) ||
      gustKmh >= 40 ||
      windKmh >= 30) {
    return HeroCondition.windy;
  } else if (flags.any((f) => f.contains('cloud') || f.contains('overcast'))) {
    return HeroCondition.overcast;
  }
  return HeroCondition.clear;
}

/// Map a window to its hero background condition (#95): WMO weather code
/// first; wind overrides non-precipitation conditions (preserving the old
/// priority where rain beats wind); legacy classifier as fallback when the
/// code is missing.
HeroCondition heroConditionFor(WeatherWindow window) {
  final code = window.weatherCode;
  final base =
      code != null ? _conditionFromCode(code) : _fallbackCondition(window);
  final gusty = (window.gustKmh ?? 0) >= 40 ||
      (window.windKmh ?? 0) >= 30 ||
      window.flags.any((f) => f.toLowerCase().contains('gust'));
  const windYields = {
    HeroCondition.clear,
    HeroCondition.partly,
    HeroCondition.overcast,
    HeroCondition.fog,
  };
  if (gusty && windYields.contains(base)) return HeroCondition.windy;
  return base;
}

class _ScorePill extends StatelessWidget {
  final double score;
  const _ScorePill({required this.score});

  @override
  Widget build(BuildContext context) {
    return Container(
      width: 52,
      height: 52,
      decoration: BoxDecoration(
        color: Colors.white.withValues(alpha: 0.2),
        shape: BoxShape.circle,
        border: Border.all(color: Colors.white.withValues(alpha: 0.5), width: 1.5),
      ),
      child: Center(
        child: Text(
          score.toStringAsFixed(1),
          style: const TextStyle(
            color: Colors.white,
            fontWeight: FontWeight.bold,
            fontSize: 16,
          ),
        ),
      ),
    );
  }
}
