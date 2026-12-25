// Filter bottom sheet — select route/window filter criteria.

import 'package:material_ui/material_ui.dart';
import '../models.dart';

class FilterSheet extends StatefulWidget {
  final FilterState initial;

  const FilterSheet({super.key, required this.initial});

  @override
  State<FilterSheet> createState() => _FilterSheetState();
}

class _FilterSheetState extends State<FilterSheet> {
  late FilterState _state;

  static const _distanceOptions = [
    (id: '', label: 'Any distance'),
    (id: '<50', label: '< 50 km'),
    (id: '50-100', label: '50–100 km'),
    (id: '100-150', label: '100–150 km'),
    (id: '>150', label: '> 150 km'),
  ];

  static const _surfaceOptions = [
    (id: '', label: 'Any surface'),
    (id: 'paved', label: 'Paved'),
    (id: 'mostly_unpaved', label: 'Gravel'),
    (id: 'mixed', label: 'Mixed'),
  ];

  static const _elevationOptions = [
    (id: '', label: 'Any elevation'),
    (id: '500', label: '≤ 500 m'),
    (id: '1000', label: '≤ 1000 m'),
    (id: '2000', label: '≤ 2000 m'),
  ];

  @override
  void initState() {
    super.initState();
    _state = widget.initial;
  }

  @override
  Widget build(BuildContext context) {
    return SafeArea(
      child: SingleChildScrollView(
        padding: const EdgeInsets.all(16),
        child: Column(
          mainAxisSize: MainAxisSize.min,
          crossAxisAlignment: CrossAxisAlignment.start,
          children: [
            const Text(
              'Filter routes',
              style: TextStyle(fontSize: 18, fontWeight: FontWeight.bold),
            ),
            const SizedBox(height: 16),
            // Distance
            _sectionLabel('Distance'),
            Wrap(
              spacing: 8,
              runSpacing: 8,
              children: _distanceOptions.map((o) {
                final selected = (_state.distanceRange ?? '') == o.id;
                return FilterChip(
                  label: Text(o.label),
                  selected: selected,
                  onSelected: (_) => setState(() {
                    _state = FilterState(
                      distanceRange: o.id.isEmpty ? null : o.id,
                      timeFilter: _state.timeFilter,
                      nearMeOnly: _state.nearMeOnly,
                      surface: _state.surface,
                      maxElevation: _state.maxElevation,
                    );
                  }),
                );
              }).toList(),
            ),
            const SizedBox(height: 16),
            // Surface
            _sectionLabel('Surface'),
            Wrap(
              spacing: 8,
              runSpacing: 8,
              children: _surfaceOptions.map((o) {
                final selected = (_state.surface ?? '') == o.id;
                return FilterChip(
                  label: Text(o.label),
                  selected: selected,
                  onSelected: (_) => setState(() {
                    _state = FilterState(
                      distanceRange: _state.distanceRange,
                      timeFilter: _state.timeFilter,
                      nearMeOnly: _state.nearMeOnly,
                      surface: o.id.isEmpty ? null : o.id,
                      maxElevation: _state.maxElevation,
                    );
                  }),
                );
              }).toList(),
            ),
            const SizedBox(height: 16),
            // Max elevation
            _sectionLabel('Max elevation'),
            Wrap(
              spacing: 8,
              runSpacing: 8,
              children: _elevationOptions.map((o) {
                final selected = (_state.maxElevation?.toString() ?? '') == o.id;
                return FilterChip(
                  label: Text(o.label),
                  selected: selected,
                  onSelected: (_) => setState(() {
                    _state = FilterState(
                      distanceRange: _state.distanceRange,
                      timeFilter: _state.timeFilter,
                      nearMeOnly: _state.nearMeOnly,
                      surface: _state.surface,
                      maxElevation: o.id.isEmpty ? null : double.tryParse(o.id),
                    );
                  }),
                );
              }).toList(),
            ),
            const SizedBox(height: 24),
            // Actions
            Row(
              children: [
                Expanded(
                  child: OutlinedButton(
                    onPressed: () => Navigator.pop(context, const FilterState()),
                    child: const Text('Reset'),
                  ),
                ),
                const SizedBox(width: 12),
                Expanded(
                  child: FilledButton(
                    onPressed: () => Navigator.pop(context, _state),
                    child: const Text('Apply'),
                  ),
                ),
              ],
            ),
          ],
        ),
      ),
    );
  }

  Widget _sectionLabel(String label) {
    return Padding(
      padding: const EdgeInsets.only(bottom: 8),
      child: Text(
        label,
        style: const TextStyle(fontSize: 13, color: Colors.grey),
      ),
    );
  }
}
