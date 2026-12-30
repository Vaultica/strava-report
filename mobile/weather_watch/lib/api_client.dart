// HTTP client for the weather-api Cloud Run service.

import 'dart:convert';
import 'package:http/http.dart' as http;
import 'models.dart';

class ApiClient {
  final String baseUrl;
  final String apiKey;

  ApiClient({required this.baseUrl, required this.apiKey});

  Map<String, String> get _headers => {
        'Content-Type': 'application/json',
        'X-API-Key': apiKey,
      };

  Future<List<WeatherWindow>> getWindows({int days = 7, double minScore = 0, int? startHour}) async {
    final params = <String, String>{
      'days': days.toString(),
      'min_score': minScore.toString(),
    };
    if (startHour != null) params['start_hour'] = startHour.toString();
    final uri = Uri.parse('$baseUrl/windows').replace(queryParameters: params);
    final resp = await http.get(uri, headers: _headers);
    if (resp.statusCode != 200) throw Exception('Failed: ${resp.body}');
    return (jsonDecode(resp.body) as List)
        .map((e) => WeatherWindow.fromJson(e as Map<String, dynamic>))
        .toList();
  }

  Future<List<WeatherWindow>> getRouteWindows(String routeId, {String? day}) async {
    final q = day != null ? '?day=$day' : '';
    final uri = Uri.parse('$baseUrl/routes/$routeId/windows$q');
    final resp = await http.get(uri, headers: _headers);
    if (resp.statusCode != 200) throw Exception('Failed: ${resp.body}');
    return (jsonDecode(resp.body) as List)
        .map((e) => WeatherWindow.fromJson(e as Map<String, dynamic>))
        .toList();
  }

  Future<List<RouteSummary>> getRoutes({
    double speedMultiplier = 1.0,
    double? lat,
    double? lon,
    double? radiusKm,
  }) async {
    final params = <String, String>{'speed_multiplier': speedMultiplier.toString()};
    if (lat != null) params['lat'] = lat.toString();
    if (lon != null) params['lon'] = lon.toString();
    if (radiusKm != null) params['radius_km'] = radiusKm.toString();
    final uri = Uri.parse('$baseUrl/routes').replace(queryParameters: params);
    final resp = await http.get(uri, headers: _headers);
    if (resp.statusCode != 200) throw Exception('Failed: ${resp.body}');
    return (jsonDecode(resp.body) as List)
        .map((e) => RouteSummary.fromJson(e as Map<String, dynamic>))
        .toList();
  }

  /// Geocode a place name using Nominatim (OpenStreetMap).
  /// Returns (lat, lon, displayName) or null if not found.
  Future<(double, double, String)?> geocodePlace(String query) async {
    final uri = Uri.https('nominatim.openstreetmap.org', '/search', {
      'q': query,
      'format': 'json',
      'limit': '1',
    });
    final resp = await http.get(uri, headers: {'User-Agent': 'RideCast/1.0'});
    if (resp.statusCode != 200) return null;
    final data = jsonDecode(resp.body) as List;
    if (data.isEmpty) return null;
    final first = data[0] as Map<String, dynamic>;
    final importance = (first['importance'] as num?)?.toDouble() ?? 0;
    if (importance < 0.25) return null;
    return (
      double.parse(first['lat'] as String),
      double.parse(first['lon'] as String),
      first['display_name'] as String? ?? query,
    );
  }

  Future<List<Alert>> getAlerts() async {
    final uri = Uri.parse('$baseUrl/alerts');
    final resp = await http.get(uri, headers: _headers);
    if (resp.statusCode != 200) throw Exception('Failed: ${resp.body}');
    return (jsonDecode(resp.body) as List)
        .map((e) => Alert.fromJson(e as Map<String, dynamic>))
        .toList();
  }

  Future<RideScore> getRideScore(
    String routeId, {
    required DateTime startTime,
    double speedMultiplier = 1.0,
  }) async {
    final uri = Uri.parse('$baseUrl/routes/$routeId/ride_score').replace(
      queryParameters: {
        'start_time': startTime.toUtc().toIso8601String(),
        'speed_multiplier': speedMultiplier.toString(),
      },
    );
    final resp = await http.get(uri, headers: _headers);
    if (resp.statusCode != 200) throw Exception('Failed: ${resp.body}');
    return RideScore.fromJson(jsonDecode(resp.body) as Map<String, dynamic>);
  }

  Future<ScoreTrend> getScoreTrend(
    String routeId, {
    required DateTime startTime,
    double speedMultiplier = 1.0,
    int days = 7,
  }) async {
    final uri = Uri.parse('$baseUrl/routes/$routeId/score-trend').replace(
      queryParameters: {
        'start_time': startTime.toUtc().toIso8601String(),
        'speed_multiplier': speedMultiplier.toString(),
        'days': days.toString(),
      },
    );
    final resp = await http.get(uri, headers: _headers);
    if (resp.statusCode != 200) throw Exception('Failed: ${resp.body}');
    return ScoreTrend.fromJson(jsonDecode(resp.body) as Map<String, dynamic>);
  }

  Future<String?> getConditionsSummary(
    String routeId, {
    required DateTime startTime,
    double speedMultiplier = 1.0,
  }) async {
    final uri = Uri.parse('$baseUrl/routes/$routeId/conditions_summary').replace(
      queryParameters: {
        'start_time': startTime.toUtc().toIso8601String(),
        'speed_multiplier': speedMultiplier.toString(),
      },
    );
    final resp = await http.get(uri, headers: _headers);
    if (resp.statusCode != 200) throw Exception('Failed: ${resp.body}');
    return (jsonDecode(resp.body) as Map<String, dynamic>)['summary'] as String?;
  }

  Future<RouteDetail> getRouteDetail(String routeId) async {
    final uri = Uri.parse('$baseUrl/routes/$routeId');
    final resp = await http.get(uri, headers: _headers);
    if (resp.statusCode != 200) throw Exception('Failed: ${resp.body}');
    return RouteDetail.fromJson(jsonDecode(resp.body) as Map<String, dynamic>);
  }
}
