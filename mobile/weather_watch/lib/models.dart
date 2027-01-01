// Data models matching the weather-api FastAPI responses.

import 'dart:math' as math;

/// Clean up API labels: replace underscores with spaces, capitalize words.
/// e.g. "Mtb_easy" → "Mtb Easy", "road_race" → "Road Race"
String _cleanLabel(String raw) {
  if (raw.isEmpty) return raw;
  return raw
      .replaceAll('_', ' ')
      .split(' ')
      .map((w) => w.isEmpty ? w : '${w[0].toUpperCase()}${w.substring(1)}')
      .join(' ');
}

class WeatherWindow {
  final String routeId;
  final String? routeName;
  final String day;
  final DateTime slotStart;
  final DateTime slotEnd;
  final double score;
  final int? precipProb;
  final double? precipMm;
  final double? windKmh;
  final double? gustKmh;
  final double? tempC;
  final int? weatherCode; // WMO code, slot severity-pick (#95)
  final int? isDay; // 0 if any hour in slot is dark (#95)
  final List<String> flags;

  WeatherWindow({
    required this.routeId,
    this.routeName,
    required this.day,
    required this.slotStart,
    required this.slotEnd,
    required this.score,
    this.precipProb,
    this.precipMm,
    this.windKmh,
    this.gustKmh,
    this.tempC,
    this.weatherCode,
    this.isDay,
    this.flags = const [],
  });

  factory WeatherWindow.fromJson(Map<String, dynamic> json) => WeatherWindow(
        routeId: json['route_id'] as String,
        routeName: json['route_name'] as String?,
        day: json['day'] as String,
        slotStart: DateTime.parse(json['slot_start'] as String),
        slotEnd: DateTime.parse(json['slot_end'] as String),
        score: (json['score'] as num).toDouble(),
        precipProb: json['precip_prob'] as int?,
        precipMm: (json['precip_mm'] as num?)?.toDouble(),
        windKmh: (json['wind_kmh'] as num?)?.toDouble(),
        gustKmh: (json['gust_kmh'] as num?)?.toDouble(),
        tempC: (json['temp_c'] as num?)?.toDouble(),
        weatherCode: json['weather_code'] as int?,
        isDay: json['is_day'] as int?,
        flags: (json['flags'] as List<dynamic>?)?.cast<String>() ?? [],
      );

  /// Synthetic window for a bookmarked ride's preferred start (#93) — the
  /// hero card shows RideScore conditions aggregated over segments, not a
  /// 3-hourly slot. Times stay UTC, matching API windows.
  factory WeatherWindow.fromRideScore(RideScore rs, {String? routeName}) {
    final segs = rs.segments;
    final temps = segs.where((s) => s.tempC != null).map((s) => s.tempC!).toList();
    final precips = segs.where((s) => s.precipProb != null).map((s) => s.precipProb!).toList();
    final winds = segs.where((s) => s.windKmh != null).map((s) => s.windKmh!).toList();
    final gusts = segs.where((s) => s.gustKmh != null).map((s) => s.gustKmh!).toList();
    final codes = segs.where((s) => s.weatherCode != null).map((s) => s.weatherCode!).toList();
    final isDays = segs.where((s) => s.isDay != null).map((s) => s.isDay!).toList();

    // Severity ranking shared with the pipeline's slot aggregation (#95)
    int severity(int c) {
      if (c == 0) {
        return 0;
      } else if (c <= 3) {
        return 1;
      } else if (c == 45 || c == 48) {
        return 2;
      } else if (c >= 51 && c <= 57) {
        return 3;
      } else if ((c >= 61 && c <= 67) ||
          (c >= 71 && c <= 77) ||
          (c >= 80 && c <= 82) ||
          c == 85 ||
          c == 86) {
        return 4;
      } else if (c >= 95) {
        return 5;
      }
      return 1;
    }

    double maxOf(List<double> l) => l.reduce((a, b) => a > b ? a : b);
    int maxIntOf(List<int> l) => l.reduce((a, b) => a > b ? a : b);

    final flags = <String>[];
    if (codes.any((c) => (c >= 71 && c <= 77) || c == 85 || c == 86)) {
      flags.add('snow');
    } else if (codes.any((c) => (c >= 51 && c <= 67) || (c >= 80 && c <= 82) || c >= 95)) {
      flags.add('rain');
    } else if (winds.isNotEmpty && maxOf(winds) >= 30) {
      flags.add('wind');
    } else if (codes.any((c) => (c >= 1 && c <= 3) || c == 45 || c == 48)) {
      flags.add('cloud');
    }

    final start = rs.startTime;
    String two(int n) => n.toString().padLeft(2, '0');
    return WeatherWindow(
      routeId: rs.routeId,
      routeName: routeName,
      day: '${start.year}-${two(start.month)}-${two(start.day)}',
      slotStart: start,
      slotEnd: start.add(Duration(minutes: (rs.totalDurationHours * 60).round())),
      score: rs.overallScore,
      precipProb: precips.isEmpty ? null : maxIntOf(precips),
      windKmh: winds.isEmpty ? null : maxOf(winds),
      gustKmh: gusts.isEmpty ? null : maxOf(gusts),
      tempC: temps.isEmpty ? null : temps.reduce((a, b) => a + b) / temps.length,
      weatherCode: codes.isEmpty
          ? null
          : codes.reduce((a, b) => severity(a) >= severity(b) ? a : b),
      isDay: isDays.isEmpty ? null : isDays.reduce((a, b) => a < b ? a : b),
      flags: flags,
    );
  }

  String get timeRange {
    final start = '${slotStart.hour.toString().padLeft(2, '0')}:00';
    final end = '${slotEnd.hour.toString().padLeft(2, '0')}:00';
    return '$start–$end';
  }
}

/// A pinned ride (#93): always surfaced in the hero card with the forecast
/// for [preferredStart] (device local time), even when filters exclude it.
/// Persisted via SharedPreferences under 'bookmarks' (JSON list).
class Bookmark {
  final String routeId;
  final DateTime preferredStart;

  const Bookmark({required this.routeId, required this.preferredStart});

  Map<String, dynamic> toJson() => {
        'routeId': routeId,
        'preferredStart': preferredStart.toIso8601String(),
      };

  factory Bookmark.fromJson(Map<String, dynamic> json) => Bookmark(
        routeId: json['routeId'] as String,
        preferredStart: DateTime.parse(json['preferredStart'] as String),
      );
}

/// Short label for a bookmark's preferred start, e.g. 'Sat 9am' (#93).
String bookmarkLabel(DateTime start) {
  const weekdays = ['Mon', 'Tue', 'Wed', 'Thu', 'Fri', 'Sat', 'Sun'];
  final hour = start.hour;
  final hour12 = hour == 0 ? 12 : hour > 12 ? hour - 12 : hour;
  final ampm = hour >= 12 ? 'pm' : 'am';
  final minute =
      start.minute == 0 ? '' : ':${start.minute.toString().padLeft(2, '0')}';
  return '${weekdays[start.weekday - 1]} $hour12$minute$ampm';
}

class RouteSummary {
  final String routeId;
  final String routeName;
  final String source;
  final String? externalUrl;
  final double distanceKm;
  final double? elevationGain;
  final double? startLat;
  final double? startLng;
  final String typeLabel;
  final String surfaceClass;
  final double? predictedSpeedKmh;
  final String? speedConfidence;
  final WeatherWindow? bestWindow;
  final List<List<double>>? geometry;

  RouteSummary({
    required this.routeId,
    required this.routeName,
    required this.source,
    this.externalUrl,
    required this.distanceKm,
    this.elevationGain,
    this.startLat,
    this.startLng,
    required this.typeLabel,
    required this.surfaceClass,
    this.predictedSpeedKmh,
    this.speedConfidence,
    this.bestWindow,
    this.geometry,
  });

  factory RouteSummary.fromJson(Map<String, dynamic> json) => RouteSummary(
        routeId: json['route_id'] as String,
        routeName: json['route_name'] as String? ?? 'Unknown route',
        source: json['source'] as String,
        externalUrl: json['external_url'] as String?,
        distanceKm: (json['distance_km'] as num?)?.toDouble() ?? 0.0,
        elevationGain: (json['elevation_gain'] as num?)?.toDouble(),
        startLat: (json['start_lat'] as num?)?.toDouble(),
        startLng: (json['start_lng'] as num?)?.toDouble(),
        typeLabel: _cleanLabel(json['type_label'] as String? ?? ''),
        surfaceClass: _cleanLabel(json['surface_class'] as String? ?? ''),
        predictedSpeedKmh: (json['predicted_speed_kmh'] as num?)?.toDouble(),
        speedConfidence: json['speed_confidence'] as String?,
        bestWindow: json['best_window'] != null
            ? WeatherWindow.fromJson(json['best_window'] as Map<String, dynamic>)
            : null,
        geometry: (json['geometry'] as List<dynamic>?)
            ?.map((p) => (p as List<dynamic>).map((c) => (c as num).toDouble()).toList())
            .toList(),
      );

  /// Haversine distance in km from a given lat/lng to this route's start.
  double? distanceFrom(double lat, double lng) {
    if (startLat == null || startLng == null) return null;
    const r = 6371.0; // Earth radius km
    final dLat = (startLat! - lat) * math.pi / 180;
    final dLng = (startLng! - lng) * math.pi / 180;
    final a = (dLat / 2) * (dLat / 2) +
        (dLng / 2) * (dLng / 2) *
        math.cos(lat * math.pi / 180) *
        math.cos(startLat! * math.pi / 180);
    return r * 2 * math.atan2(math.sqrt(a), math.sqrt(1 - a));
  }
}

class Alert {
  final String alertId;
  final String routeId;
  final String ruleId;
  final DateTime slotStart;
  final double score;
  final DateTime createdAt;
  final DateTime? notifiedAt;

  Alert({
    required this.alertId,
    required this.routeId,
    required this.ruleId,
    required this.slotStart,
    required this.score,
    required this.createdAt,
    this.notifiedAt,
  });

  factory Alert.fromJson(Map<String, dynamic> json) => Alert(
        alertId: json['alert_id'] as String,
        routeId: json['route_id'] as String,
        ruleId: json['rule_id'] as String,
        slotStart: DateTime.parse(json['slot_start'] as String),
        score: (json['score'] as num).toDouble(),
        createdAt: DateTime.parse(json['created_at'] as String),
        notifiedAt: json['notified_at'] != null
            ? DateTime.parse(json['notified_at'] as String)
            : null,
      );
}

class SegmentScore {
  final int segmentIndex;
  final DateTime arrivalTime;
  final DateTime forecastTime;
  final double score;
  final double? tempC;
  final int? precipProb;
  final double? precipMm;
  final double? windKmh;
  final double? windDirection;
  final double? travelBearing;
  final double? relativeWindAngle;
  final String? relativeWind;
  final double? gustKmh;
  final int? weatherCode;
  final int? isDay;

  SegmentScore({
    required this.segmentIndex,
    required this.arrivalTime,
    required this.forecastTime,
    required this.score,
    this.tempC,
    this.precipProb,
    this.precipMm,
    this.windKmh,
    this.windDirection,
    this.travelBearing,
    this.relativeWindAngle,
    this.relativeWind,
    this.gustKmh,
    this.weatherCode,
    this.isDay,
  });

  factory SegmentScore.fromJson(Map<String, dynamic> json) => SegmentScore(
        segmentIndex: json['segment_index'] as int,
        arrivalTime: DateTime.parse(json['arrival_time'] as String),
        forecastTime: DateTime.parse(json['forecast_time'] as String),
        score: (json['score'] as num).toDouble(),
        tempC: (json['temp_c'] as num?)?.toDouble(),
        precipProb: json['precip_prob'] as int?,
        precipMm: (json['precip_mm'] as num?)?.toDouble(),
        windKmh: (json['wind_kmh'] as num?)?.toDouble(),
        windDirection: (json['wind_direction'] as num?)?.toDouble(),
        travelBearing: (json['travel_bearing'] as num?)?.toDouble(),
        relativeWindAngle: (json['relative_wind_angle'] as num?)?.toDouble(),
        relativeWind: json['relative_wind'] as String?,
        gustKmh: (json['gust_kmh'] as num?)?.toDouble(),
        weatherCode: json['weather_code'] as int?,
        isDay: json['is_day'] as int?,
      );
}

class RideScore {
  final String routeId;
  final DateTime startTime;
  final double totalDurationHours;
  final double predictedSpeedKmh;
  final String? speedConfidence;
  final double overallScore;
  final List<SegmentScore> segments;

  RideScore({
    required this.routeId,
    required this.startTime,
    required this.totalDurationHours,
    required this.predictedSpeedKmh,
    this.speedConfidence,
    required this.overallScore,
    required this.segments,
  });

  factory RideScore.fromJson(Map<String, dynamic> json) => RideScore(
        routeId: json['route_id'] as String,
        startTime: DateTime.parse(json['start_time'] as String),
        totalDurationHours: (json['total_duration_hours'] as num).toDouble(),
        predictedSpeedKmh: (json['predicted_speed_kmh'] as num).toDouble(),
        speedConfidence: json['speed_confidence'] as String?,
        overallScore: (json['overall_score'] as num).toDouble(),
        segments: (json['segments'] as List<dynamic>)
            .map((e) => SegmentScore.fromJson(e as Map<String, dynamic>))
            .toList(),
      );
}

class ScoreTrendPoint {
  final DateTime ingestedAt;
  final double overallScore;
  final int segmentCount;

  ScoreTrendPoint({
    required this.ingestedAt,
    required this.overallScore,
    required this.segmentCount,
  });

  factory ScoreTrendPoint.fromJson(Map<String, dynamic> json) => ScoreTrendPoint(
        ingestedAt: DateTime.parse(json['ingested_at'] as String),
        overallScore: (json['overall_score'] as num).toDouble(),
        segmentCount: json['segment_count'] as int,
      );
}

class ScoreTrendExclusion {
  final DateTime ingestedAt;
  final String reason;

  ScoreTrendExclusion({required this.ingestedAt, required this.reason});

  factory ScoreTrendExclusion.fromJson(Map<String, dynamic> json) =>
      ScoreTrendExclusion(
        ingestedAt: DateTime.parse(json['ingested_at'] as String),
        reason: json['reason'] as String,
      );
}

class ScoreTrend {
  final String routeId;
  final DateTime startTime;
  final DateTime asOf;
  final double speedMultiplier;
  final String coverageStatus;
  final List<ScoreTrendPoint> points;
  final List<ScoreTrendExclusion> exclusions;

  ScoreTrend({
    required this.routeId,
    required this.startTime,
    required this.asOf,
    required this.speedMultiplier,
    required this.coverageStatus,
    required this.points,
    required this.exclusions,
  });

  factory ScoreTrend.fromJson(Map<String, dynamic> json) => ScoreTrend(
        routeId: json['route_id'] as String,
        startTime: DateTime.parse(json['start_time'] as String),
        asOf: DateTime.parse(json['as_of'] as String),
        speedMultiplier: (json['speed_multiplier'] as num).toDouble(),
        coverageStatus: json['coverage_status'] as String,
        points: (json['points'] as List<dynamic>)
            .map((e) => ScoreTrendPoint.fromJson(e as Map<String, dynamic>))
            .toList(),
        exclusions: (json['exclusions'] as List<dynamic>)
            .map((e) => ScoreTrendExclusion.fromJson(e as Map<String, dynamic>))
            .toList(),
      );
}

class RoutePoint {
  final double lat;
  final double lon;
  final double? elevation;

  RoutePoint({
    required this.lat,
    required this.lon,
    this.elevation,
  });

  factory RoutePoint.fromJson(Map<String, dynamic> json) => RoutePoint(
        lat: (json['lat'] as num).toDouble(),
        lon: (json['lon'] as num).toDouble(),
        elevation: (json['elevation'] as num?)?.toDouble(),
      );
}

class RouteDetail {
  final String routeId;
  final String name;
  final String? description;
  final List<RoutePoint> points;

  RouteDetail({
    required this.routeId,
    required this.name,
    this.description,
    required this.points,
  });

  factory RouteDetail.fromJson(Map<String, dynamic> json) => RouteDetail(
        routeId: json['route_id'] as String,
        name: json['name'] as String,
        description: json['description'] as String?,
        points: (json['points'] as List<dynamic>)
            .map((e) => RoutePoint.fromJson(e as Map<String, dynamic>))
            .toList(),
      );
}

/// Filter criteria for routes/windows. Persisted via SharedPreferences.
class FilterState {
  final String? distanceRange; // null=any, '<50', '50-100', '100-150', '>150'
  final String timeFilter; // 'now', '+2h', '+6h', 'tomorrow', 'date', 'all' (mock only)
  final bool nearMeOnly;
  final String? surface; // null=any, 'paved', 'gravel', 'mixed'
  final double? maxElevation; // null=any

  const FilterState({
    this.distanceRange,
    this.timeFilter = 'now',
    this.nearMeOnly = false,
    this.surface,
    this.maxElevation,
  });

  FilterState copyWith({
    String? distanceRange,
    String? timeFilter,
    bool? nearMeOnly,
    String? surface,
    double? maxElevation,
  }) {
    return FilterState(
      distanceRange: distanceRange ?? this.distanceRange,
      timeFilter: timeFilter ?? this.timeFilter,
      nearMeOnly: nearMeOnly ?? this.nearMeOnly,
      surface: surface ?? this.surface,
      maxElevation: maxElevation ?? this.maxElevation,
    );
  }

  Map<String, dynamic> toJson() => {
        'distanceRange': distanceRange,
        'timeFilter': timeFilter,
        'nearMeOnly': nearMeOnly,
        'surface': surface,
        'maxElevation': maxElevation,
      };

  factory FilterState.fromJson(Map<String, dynamic> json) => FilterState(
        distanceRange: json['distanceRange'] as String?,
        timeFilter: json['timeFilter'] as String? ?? 'now',
        nearMeOnly: json['nearMeOnly'] as bool? ?? false,
        surface: json['surface'] as String?,
        maxElevation: (json['maxElevation'] as num?)?.toDouble(),
      );
}
