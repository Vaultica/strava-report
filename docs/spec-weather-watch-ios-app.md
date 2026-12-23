# Technical Spec: Weather Window Watch — iOS Companion App (Phase 2)

**Status:** Proposed — not yet built
**Phase:** 2 of 3 (Phase 1 backend ✅ deployed, Phase 3 push notifications ⏳ later)
**Related:** `docs/spec-weather-window-watch.md` (if exists), CHANGELOG.md (Phase 1 deployment), handoff brief `strava-companion-handoff-brief.md`

---

## 1. Goal

A thin **Flutter iOS app** ("What should I ride this weekend?") that calls the
existing `weather-api` Cloud Run service and surfaces the best riding windows,
route details, and alert rules. Solo-user tool — no multi-tenant, no offline
mode, no ride logging.

## 2. Decisions (final)

| Topic | Decision |
| --- | --- |
| Mobile stack | **Flutter** (Dart) — iOS first; React Native rejected (no JS background) |
| Backend | Reuse existing `weather-api` Cloud Run service (Phase 1) — **no new GCP infra** |
| Auth | `X-API-Key` header, key stored in `shared_preferences` on device |
| Push notifications | **Phase 3 only** — FCM via Pub/Sub trigger on new alerts |
| Testing | iOS Simulator (no physical device required for v1) |
| Distribution | TestFlight internal testing (requires Apple Developer account, $99/yr) |
| Data mode | Mock-data toggle so UI is testable before/independent of live API |

## 3. Screens (MVP)

| # | Screen | Contents |
| --- | --- | --- |
| 1 | **This Week** (home) | Hero card: best window of the week + one-line rationale. Window cards grouped by day, sorted by score: route, slot, score badge, km/D+, flag chips, key metrics. Tap → detail. |
| 2 | **Route detail** | Score, route facts, "why this window" explanation, hourly score chart, metric tiles (rain chance / wind / temp with good-bad coloring), "Add alert for this window" action. |
| 3 | **Routes** | All routes with best upcoming window as action button. |
| 4 | **Alerts** | Rule list with on/off switches + alert history feed. |

App requirements: mock-data mode toggle, pull-to-refresh, poll on open
(no background sync in v1).

**Out of scope:** ride logging (Strava stays source of truth), maps,
multi-user, offline caching.

## 4. API Endpoints Consumed

Base: `https://weather-api-<hash>.run.app/v1`. Auth: `X-API-Key` header.

| Endpoint | Returns |
| --- | --- |
| `GET /windows?days=7&min_score=0` | Best window per route per day, sorted by score |
| `GET /routes/{id}/windows?day=YYYY-MM-DD` | All slots for one route + hourly timeline |
| `GET /routes` | Routes with best upcoming window |
| `GET /alerts` | Alert rules + history |
| `PUT /alerts/{rule_id}` | Toggle a rule |

Response JSON fields: `route_id`, `day`, `slot_start`, `score`, `precip_prob`,
`wind_kmh`, `temp_c`, `flags`.

## 5. Dependencies

| Package | Purpose |
| --- | --- |
| `http` / `dio` | HTTP calls to FastAPI backend |
| `intl` | Date/time formatting |
| `fl_chart` | Hourly score chart on route detail |
| `shared_preferences` | API key + mock-data toggle storage |
| `provider` / `riverpod` | State management |

## 6. Project Structure

```
lib/
├── main.dart              # App entry point
├── api_client.dart        # HTTP calls to weather-api
├── models.dart            # Data classes (Route, Window, Alert)
├── screens/
│   ├── home_screen.dart   # This Week: hero card + window list
│   ├── route_detail.dart  # Score, chart, metrics, explanation
│   ├── routes_screen.dart # All routes with best window
│   └── alerts_screen.dart # Rule toggles + alert history
└── widgets/
    ├── score_badge.dart   # Color-coded score display
    └── window_card.dart   # Reusable window card
```

## 7. Prerequisites (not yet installed)

| Tool | Cost | Status |
| --- | --- | --- |
| Flutter SDK | Free | Not installed |
| Xcode | Free (Mac App Store, ~10GB) | Not installed |
| Apple Developer account | $99/yr | Not created |
| CocoaPods | Free | Bundled with Xcode |

Install commands (when ready):

```bash
brew install --cask flutter
sudo xcodebuild -license accept   # after installing Xcode from App Store
flutter doctor                     # verify setup
```

## 8. Effort Estimate

| Task | Complexity |
| --- | --- |
| Install Flutter + Xcode + Apple Developer account | 1-2 hours (mostly downloads/approval) |
| Scaffold project + API client + auth | 2-3 hours |
| Build 4 screens with mock data | 1-2 days |
| Wire to live API + pull-to-refresh | Half a day |
| TestFlight deployment | Half a day (signing, provisioning) |

**Realistic: 3-5 days part-time**, including Dart/Flutter learning curve.

## 9. Deployment

1. Build in Xcode → archive → upload to App Store Connect
2. TestFlight picks up build → install on device/simulator via TestFlight app
3. Internal testing only (no App Store review for internal testers)

## 10. Open Questions / TODO

- [ ] Create Apple Developer account ($99/yr) — needed for TestFlight
- [ ] Install Flutter SDK + Xcode on dev machine
- [ ] Confirm iOS Simulator reliability for this app's use case
- [ ] Scaffold Flutter project
- [ ] Implement API client layer
- [ ] Build 4 screens (mock data first, then live API)
- [ ] TestFlight internal deployment
- [ ] Phase 3: FCM push notifications (separate spec)
