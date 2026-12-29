// RideCast — app entry point.

import 'dart:convert';
import 'package:material_ui/material_ui.dart';
import 'package:shared_preferences/shared_preferences.dart';
import 'package:geolocator/geolocator.dart';
import 'api_client.dart';
import 'models.dart';
import 'mock_data.dart';
import 'screens/home_screen.dart';
import 'screens/alerts_screen.dart';
import 'widgets/filter_sheet.dart';
import 'widgets/ridecast_logo.dart';

void main() => runApp(const WeatherWatchApp());

class WeatherWatchApp extends StatelessWidget {
  const WeatherWatchApp({super.key});

  @override
  Widget build(BuildContext context) {
    return MaterialApp(
      title: 'RideCast',
      theme: ThemeData(colorScheme: .fromSeed(seedColor: Colors.blue)),
      home: const MainScreen(),
    );
  }
}

class MainScreen extends StatefulWidget {
  const MainScreen({super.key});

  @override
  State<MainScreen> createState() => _MainScreenState();
}

class _MainScreenState extends State<MainScreen> {
  int _index = 0;
  String _apiKey = '';
  FilterState _filters = const FilterState();
  // Build-time flag: --dart-define=API_ENV=qa switches to QA dataset API
  static const _apiEnv = String.fromEnvironment('API_ENV', defaultValue: 'prod');
  final String _baseUrl = _apiEnv == 'qa'
      ? 'https://weather-api-qa-759946514926.europe-west2.run.app'
      : 'https://weather-api-759946514926.europe-west2.run.app';

  // Build-time flag: flutter run --dart-define=USE_MOCK=true
  bool get _useMock => bool.fromEnvironment('USE_MOCK');

  List<WeatherWindow> _windows = [];
  List<RouteSummary> _routes = [];
  List<Alert> _alerts = [];
  List<Bookmark> _bookmarks = []; // #93
  List<WeatherWindow> _pinnedWindows = []; // #93 — synthetic hero windows
  bool _loading = false;
  Position? _userPosition;
  DateTime? _lastUpdated;

  // Geo search filter
  double? _geoLat;
  double? _geoLon;
  String? _geoPlaceName;
  static const double _geoRadiusKm = 10;

  @override
  void initState() {
    super.initState();
    _init();
  }

  Future<void> _init() async {
    await _loadPrefs();
    await _loadData();
    _getLocation();
  }

  Future<void> _getLocation() async {
    try {
      final serviceEnabled = await Geolocator.isLocationServiceEnabled();
      if (!serviceEnabled) return;
      final permission = await Geolocator.checkPermission();
      if (permission == LocationPermission.denied) {
        final requested = await Geolocator.requestPermission();
        if (requested == LocationPermission.denied) return;
      }
      if (permission == LocationPermission.deniedForever) return;
      final position = await Geolocator.getCurrentPosition();
      if (mounted) setState(() => _userPosition = position);
    } catch (_) {
      // Location unavailable — routes list will show all routes
    }
  }

  Future<void> _loadPrefs() async {
    final prefs = await SharedPreferences.getInstance();
    _apiKey = prefs.getString('api_key') ?? '';
    final filtersJson = prefs.getString('filters');
    if (_useMock) {
      _filters = const FilterState(timeFilter: 'all');
    } else if (filtersJson != null) {
      _filters = FilterState.fromJson(jsonDecode(filtersJson));
    }
    final bookmarksJson = prefs.getString('bookmarks');
    if (bookmarksJson != null) {
      _bookmarks = (jsonDecode(bookmarksJson) as List)
          .map((e) => Bookmark.fromJson(e as Map<String, dynamic>))
          .toList();
    }
    // Prompt for API key on first launch if not in mock mode
    if (!_useMock && _apiKey.isEmpty && mounted) {
      final key = await _promptApiKey();
      if (key != null && key.isNotEmpty) {
        _apiKey = key;
        final prefs = await SharedPreferences.getInstance();
        await prefs.setString('api_key', key);
      }
    }
  }

  Future<void> _saveFilters() async {
    if (_useMock) return;
    final prefs = await SharedPreferences.getInstance();
    await prefs.setString('filters', jsonEncode(_filters.toJson()));
  }

  /// Refetch RideCast scores for bookmarked rides whose preferred start is
  /// still ahead, and rebuild their synthetic hero windows (#93). Expired
  /// pins stay stored but are not pinned; failures (e.g. beyond the forecast
  /// horizon) skip that pin.
  Future<void> _reloadPinned() async {
    if (_useMock || _apiKey.isEmpty) return;
    final prefs = await SharedPreferences.getInstance();
    final json = prefs.getString('bookmarks');
    final bookmarks = json == null
        ? <Bookmark>[]
        : (jsonDecode(json) as List)
            .map((e) => Bookmark.fromJson(e as Map<String, dynamic>))
            .toList();
    final now = DateTime.now();
    final api = ApiClient(baseUrl: _baseUrl, apiKey: _apiKey);
    final pinned = <WeatherWindow>[];
    for (final b in bookmarks) {
      if (!b.preferredStart.isAfter(now)) continue;
      try {
        final score = await api.getRideScore(b.routeId, startTime: b.preferredStart);
        RouteSummary? route;
        for (final r in _routes) {
          if (r.routeId == b.routeId) {
            route = r;
            break;
          }
        }
        pinned.add(WeatherWindow.fromRideScore(score, routeName: route?.routeName));
      } catch (_) {}
    }
    if (mounted) {
      setState(() {
        _bookmarks = bookmarks;
        _pinnedWindows = pinned;
      });
    }
  }

  Future<void> _openFilterSheet() async {
    final result = await showModalBottomSheet<FilterState>(
      context: context,
      builder: (_) => FilterSheet(initial: _filters),
    );
    if (result != null) {
      setState(() => _filters = result);
      await _saveFilters();
    }
  }

  Future<String?> _promptApiKey() async {
    final controller = TextEditingController();
    return showDialog<String>(
      context: context,
      builder: (ctx) => AlertDialog(
        title: const Text('Enter API Key'),
        content: TextField(
          controller: controller,
          obscureText: true,
          decoration: const InputDecoration(
            labelText: 'API Key',
            hintText: 'From Keychain: strava-report/weather-api-key',
            border: OutlineInputBorder(),
          ),
        ),
        actions: [
          TextButton(
            onPressed: () => Navigator.pop(ctx),
            child: const Text('Cancel'),
          ),
          FilledButton(
            onPressed: () => Navigator.pop(ctx, controller.text),
            child: const Text('Save'),
          ),
        ],
      ),
    );
  }

  Future<void> _loadData() async {
    setState(() => _loading = true);
    if (_useMock) {
      setState(() {
        _windows = mockWindows;
        _routes = mockRoutes;
        _alerts = mockAlerts;
        _lastUpdated = null;
        _loading = false;
      });
      return;
    }
    if (_apiKey.isEmpty) {
      setState(() => _loading = false);
      return;
    }
    try {
      final api = ApiClient(baseUrl: _baseUrl, apiKey: _apiKey);
      final hasGeo = _geoLat != null && _geoLon != null;
      final results = await Future.wait([
        api.getWindows(),
        api.getRoutes(
          lat: hasGeo ? _geoLat : null,
          lon: hasGeo ? _geoLon : null,
          radiusKm: hasGeo ? _geoRadiusKm : null,
        ),
        api.getAlerts(),
      ]);
      var routes = results[1] as List<RouteSummary>;
      var windows = results[0] as List<WeatherWindow>;
      // When geo filter is active, API returns only nearby routes —
      // also filter windows to match those routes
      if (hasGeo) {
        final routeIds = routes.map((r) => r.routeId).toSet();
        windows = windows.where((w) => routeIds.contains(w.routeId)).toList();
      }
      setState(() {
        _windows = windows;
        _routes = routes;
        _alerts = results[2] as List<Alert>;
        _loading = false;
        _lastUpdated = DateTime.now();
      });
      await _reloadPinned();
    } catch (e) {
      setState(() => _loading = false);
      if (mounted) {
        ScaffoldMessenger.of(context).showSnackBar(
          SnackBar(content: Text('Error: $e')),
        );
      }
    }
  }

  Future<void> _openSearchDialog() async {
    final controller = TextEditingController(text: _geoPlaceName ?? '');
    final result = await showDialog<String>(
      context: context,
      builder: (ctx) => AlertDialog(
        title: const Text('Search by location'),
        content: TextField(
          controller: controller,
          autofocus: true,
          decoration: const InputDecoration(
            labelText: 'Place',
            hintText: 'e.g. Provence, France',
            border: OutlineInputBorder(),
          ),
          onSubmitted: (_) => Navigator.pop(ctx, 'search'),
        ),
        actions: [
          TextButton(
            onPressed: () => Navigator.pop(ctx),
            child: const Text('Cancel'),
          ),
          FilledButton(
            onPressed: () => Navigator.pop(ctx, 'search'),
            child: const Text('Search'),
          ),
        ],
      ),
    );
    if (result == null) return;
    final query = controller.text.trim();
    if (query.isEmpty) return;

    final api = ApiClient(baseUrl: _baseUrl, apiKey: _apiKey);
    setState(() => _loading = true);
    try {
      final geo = await api.geocodePlace(query);
      if (geo == null) {
        if (mounted) {
          ScaffoldMessenger.of(context).showSnackBar(
            SnackBar(content: Text('Place not found: $query')),
          );
        }
        setState(() => _loading = false);
        return;
      }
      setState(() {
        _geoLat = geo.$1;
        _geoLon = geo.$2;
        _geoPlaceName = geo.$3;
        // Clear filters that conflict with geo search (distance, surface,
        // elevation, near-me — all filter by something other than the place)
        _filters = FilterState(timeFilter: _filters.timeFilter);
      });
      await _saveFilters();
      await _loadData();
    } catch (e) {
      setState(() => _loading = false);
      if (mounted) {
        ScaffoldMessenger.of(context).showSnackBar(
          SnackBar(content: Text('Search error: $e')),
        );
      }
    }
  }

  void _clearGeoFilter() {
    setState(() {
      _geoLat = null;
      _geoLon = null;
      _geoPlaceName = null;
    });
    _loadData();
  }

  @override
  Widget build(BuildContext context) {
    final screens = [
      HomeScreen(
        windows: _windows,
        routes: _routes,
        userPosition: _userPosition,
        filters: _filters,
        lastUpdated: _lastUpdated,
        bookmarks: _bookmarks,
        pinnedWindows: _pinnedWindows,
        onBookmarksChanged: _reloadPinned,
        onFiltersChanged: (f) => setState(() {
          _filters = f;
          _saveFilters();
        }),
        onOpenFilterSheet: _openFilterSheet,
        onRefresh: _loadData,
      ),
      AlertsScreen(alerts: _alerts),
    ];

    return Scaffold(
      appBar: AppBar(
        centerTitle: true,
        leading: IconButton(
          icon: const Icon(Icons.search),
          onPressed: _openSearchDialog,
          tooltip: 'Search by location',
        ),
        title: Row(
          mainAxisSize: MainAxisSize.min,
          children: [
            const RideCastLogo(size: 28),
            const SizedBox(width: 8),
            const Text(
              'RIDECAST',
              style: TextStyle(
                fontFamily: 'Barlow Condensed',
                fontSize: 23,
                fontWeight: FontWeight.w600,
                letterSpacing: 0.46,
              ),
            ),
          ],
        ),
        actions: [
          IconButton(
            icon: const Icon(Icons.filter_list),
            onPressed: _openFilterSheet,
            tooltip: 'Filters',
          ),
          if (_loading)
            const Padding(
              padding: EdgeInsets.all(16),
              child: SizedBox(
                width: 20,
                height: 20,
                child: CircularProgressIndicator(strokeWidth: 2),
              ),
            ),
        ],
      ),
      body: Column(
        children: [
          if (_useMock)
            Container(
              width: double.infinity,
              padding: const EdgeInsets.symmetric(horizontal: 16, vertical: 8),
              color: Colors.orange[50],
              child: const Text(
                'MOCK DATA — NOT LIVE FORECASTS',
                textAlign: TextAlign.center,
                style: TextStyle(fontSize: 13, fontWeight: FontWeight.bold),
              ),
            ),
          if (_geoPlaceName != null)
            Container(
              width: double.infinity,
              padding: const EdgeInsets.symmetric(horizontal: 16, vertical: 8),
              color: Colors.blue[50],
              child: Row(
                children: [
                  const Icon(Icons.location_on, size: 18, color: Colors.blue),
                  const SizedBox(width: 8),
                  Expanded(
                    child: Text(
                      'Within ${_geoRadiusKm.toInt()}km of $_geoPlaceName',
                      style: const TextStyle(fontSize: 13),
                      overflow: TextOverflow.ellipsis,
                    ),
                  ),
                  TextButton(
                    onPressed: _clearGeoFilter,
                    child: const Text('Clear', style: TextStyle(fontSize: 13)),
                  ),
                ],
              ),
            ),
          Expanded(
            child: _loading && _windows.isEmpty
                ? const Center(child: CircularProgressIndicator())
                : screens[_index],
          ),
        ],
      ),
      bottomNavigationBar: NavigationBar(
        selectedIndex: _index,
        onDestinationSelected: (i) => setState(() => _index = i),
        destinations: const [
          NavigationDestination(icon: Icon(Icons.calendar_today), label: 'This Week'),
          NavigationDestination(icon: Icon(Icons.notifications), label: 'Alerts'),
        ],
      ),
    );
  }
}
