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

  Future<List<RouteSummary>> getRoutes({double speedMultiplier = 1.0}) async {
    final uri = Uri.parse('$baseUrl/routes').replace(
      queryParameters: {'speed_multiplier': speedMultiplier.toString()},
    );
    final resp = await http.get(uri, headers: _headers);
    if (resp.statusCode != 200) throw Exception('Failed: ${resp.body}');
    return (jsonDecode(resp.body) as List)
        .map((e) => RouteSummary.fromJson(e as Map<String, dynamic>))
        .toList();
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

  Future<RouteDetail> getRouteDetail(String routeId) async {
    final uri = Uri.parse('$baseUrl/routes/$routeId');
    final resp = await http.get(uri, headers: _headers);
    if (resp.statusCode != 200) throw Exception('Failed: ${resp.body}');
    return RouteDetail.fromJson(jsonDecode(resp.body) as Map<String, dynamic>);
  }
}
