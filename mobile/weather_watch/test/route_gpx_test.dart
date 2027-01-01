import 'dart:convert';

import 'package:flutter/services.dart';
import 'package:flutter_test/flutter_test.dart';
import 'package:http/http.dart' as http;
import 'package:http/testing.dart';
import 'package:material_ui/material_ui.dart';
import 'package:shared_preferences/shared_preferences.dart';
import 'package:weather_watch/models.dart';
import 'package:weather_watch/screens/route_detail_screen.dart';

void main() {
  const dialog = MethodChannel('flutter_file_dialog');

  testWidgets('export saves the GPX bytes, handles cancellation and allows retry',
      (tester) async {
    SharedPreferences.setMockInitialValues({'api_key': 'test-key'});
    final start = DateTime.utc(2026, 12, 29, 9);
    final window = WeatherWindow(
      routeId: 'strava:123',
      routeName: 'Café/West',
      day: '2026-12-29',
      slotStart: start,
      slotEnd: start.add(const Duration(hours: 1)),
      score: 80,
    );
    final bytes = utf8.encode('<gpx><trk><name>Café</name></trk></gpx>');
    final saves = <MethodCall>[];
    final messenger = tester.binding.defaultBinaryMessenger;
    messenger.setMockMethodCallHandler(dialog, (call) async {
      saves.add(call);
      return saves.length == 1 ? null : 'route.gpx';
    });
    addTearDown(() => messenger.setMockMethodCallHandler(dialog, null));

    final requests = <http.Request>[];
    final client = MockClient((request) async {
      requests.add(request);
      if (requests.length == 2) return http.Response('Not found', 404);
      return http.Response.bytes(bytes, 200, headers: {'content-type': 'application/gpx+xml'});
    });
    await http.runWithClient(() async {
      await tester.pumpWidget(MaterialApp(home: RouteDetailScreen(window: window)));
      await tester.pumpAndSettle();
      final button = find.byTooltip('Export GPX');
      await tester.tap(button);
      await tester.pumpAndSettle();
      expect(requests.single.url.pathSegments, ['routes', 'strava:123', 'gpx']);
      expect(requests.single.headers['X-API-Key'], 'test-key');
      expect(saves.single.method, 'saveFile');
      expect(saves.single.arguments['fileName'], 'RideCast-Café_West.gpx');
      expect(saves.single.arguments['data'], bytes);
      expect(find.text('GPX saved'), findsNothing);

      await tester.tap(button);
      await tester.pumpAndSettle();
      expect(saves, hasLength(1));
      expect(find.textContaining('Could not export GPX'), findsOneWidget);
      await tester.pump(const Duration(seconds: 5));
      await tester.pumpAndSettle();

      await tester.tap(button);
      await tester.pumpAndSettle();
      expect(saves, hasLength(2));
      expect(find.text('GPX saved'), findsOneWidget);
    }, () => client);
  }, variant: const TargetPlatformVariant({TargetPlatform.iOS, TargetPlatform.android}));
}
