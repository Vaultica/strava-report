// Alerts screen — rule toggles + alert history.

import 'package:material_ui/material_ui.dart';
import '../models.dart';

class AlertsScreen extends StatelessWidget {
  final List<Alert> alerts;

  const AlertsScreen({super.key, required this.alerts});

  @override
  Widget build(BuildContext context) {
    return ListView(
      children: [
        // Rule toggles
        const Padding(
          padding: EdgeInsets.all(16),
          child: Text('Alert rules', style: TextStyle(fontSize: 18, fontWeight: FontWeight.bold)),
        ),
        Card(
          margin: const EdgeInsets.symmetric(horizontal: 16),
          child: SwitchListTile(
            title: const Text('Weekend morning (score ≥ 8)'),
            subtitle: const Text('Get notified for great weekend rides'),
            value: true,
            onChanged: (v) {},
          ),
        ),
        // History
        const Padding(
          padding: EdgeInsets.fromLTRB(16, 24, 16, 8),
          child: Text('Alert history', style: TextStyle(fontSize: 18, fontWeight: FontWeight.bold)),
        ),
        if (alerts.isEmpty)
          const Padding(
            padding: EdgeInsets.all(16),
            child: Text('No alerts yet'),
          )
        else
          ...alerts.map((a) => Card(
                margin: const EdgeInsets.symmetric(horizontal: 16, vertical: 4),
                child: ListTile(
                  leading: const Icon(Icons.notifications_active, color: Colors.orange),
                  title: Text('Route $a.routeId scored ${a.score.toStringAsFixed(1)}'),
                  subtitle: Text('${a.ruleId} · ${a.slotStart.toLocal()}'),
                  trailing: a.notifiedAt != null
                      ? const Icon(Icons.check_circle, color: Colors.green)
                      : const Icon(Icons.schedule, color: Colors.grey),
                ),
              )),
      ],
    );
  }
}
