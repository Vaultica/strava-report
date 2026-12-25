// Data models matching the weather-api FastAPI responses.

import 'dart:math' as math;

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
        flags: (json['flags'] as List<dynamic>?)?.cast<String>() ?? [],
      );

  String get timeRange {
    final start = '${slotStart.hour.toString().padLeft(2, '0')}:00';
    final end = '${slotEnd.hour.toString().padLeft(2, '0')}:00';
    return '$start–$end';
  }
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
  });

  factory RouteSummary.fromJson(Map<String, dynamic> json) => RouteSummary(
        routeId: json['route_id'] as String,
        routeName: json['route_name'] as String,
        source: json['source'] as String,
        externalUrl: json['external_url'] as String?,
        distanceKm: (json['distance_km'] as num).toDouble(),
        elevationGain: (json['elevation_gain'] as num?)?.toDouble(),
        startLat: (json['start_lat'] as num?)?.toDouble(),
        startLng: (json['start_lng'] as num?)?.toDouble(),
        typeLabel: json['type_label'] as String,
        surfaceClass: json['surface_class'] as String,
        predictedSpeedKmh: (json['predicted_speed_kmh'] as num?)?.toDouble(),
        speedConfidence: json['speed_confidence'] as String?,
        bestWindow: json['best_window'] != null
            ? WeatherWindow.fromJson(json['best_window'] as Map<String, dynamic>)
            : null,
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
