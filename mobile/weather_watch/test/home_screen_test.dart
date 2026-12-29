import 'package:flutter_test/flutter_test.dart';
import 'package:weather_watch/screens/home_screen.dart';

void main() {
  test('anchors to start hour when before it (UTC frame)', () {
    final early = DateTime.utc(2026, 12, 29, 6, 30);
    expect(anchorToStartHour(early, 9), DateTime.utc(2026, 12, 29, 9));
  });

  test('anchors at 08:59 but not at 09:00', () {
    expect(anchorToStartHour(DateTime.utc(2026, 12, 29, 8, 59), 9),
        DateTime.utc(2026, 12, 29, 9));
    final at9 = DateTime.utc(2026, 12, 29, 9, 0);
    expect(anchorToStartHour(at9, 9), at9);
  });

  test('leaves times after the start hour unchanged', () {
    final morning = DateTime.utc(2026, 12, 29, 9, 30);
    expect(anchorToStartHour(morning, 9), morning);
    final evening = DateTime.utc(2026, 12, 29, 19, 0);
    expect(anchorToStartHour(evening, 9), evening);
  });
}
