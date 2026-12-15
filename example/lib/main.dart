import 'dart:convert';
import 'dart:typed_data';

import 'package:flutter/widgets.dart';
import 'package:resilient_network_kit/resilient_network_kit.dart';

void main() {
  runApp(const ResilientKitExampleApp());
}

class ResilientKitExampleApp extends StatelessWidget {
  const ResilientKitExampleApp({super.key});

  @override
  Widget build(BuildContext context) {
    return WidgetsApp(
      title: 'resilient_network_kit Example',
      color: const Color(0xFF006A60),
      builder: (_, __) => const ExampleHomePage(),
    );
  }
}

class ExampleHomePage extends StatefulWidget {
  const ExampleHomePage({super.key});

  @override
  State<ExampleHomePage> createState() => _ExampleHomePageState();
}

class _ExampleHomePageState extends State<ExampleHomePage> {
  ResilientNetworkKit? _kit;
  NetworkQualitySnapshot? _snapshot;
  final List<String> _logs = <String>[];
  int _pendingCount = 0;

  @override
  void initState() {
    super.initState();
    _initKit();
  }

  Future<void> _initKit() async {
    final db = await FieldAppDatabase.openInMemory();
    final auth = AuthSessionManager(store: InMemorySecureStore());

    final kit = await ResilientNetworkKit.initialize(
      ResilientNetworkConfig(
        cloudBaseUrl: 'https://msg-api.example.com',
        uploadBaseUrl: 'https://upload.example.com',
        edgeBaseUrl: 'https://edge.station.local:8443',
        stationId: 'STATION-DEMO-01',
        enableNativeHttpAdapter: false,
        enableWebSocket: false,
        autoStartBackground: false,
        overrideDb: db,
        overrideAuthManager: auth,
        customOutboxExecutors: {
          'work_order': (mutation) async {
            final data = jsonDecode(utf8.decode(mutation.payloadBytes))
                as Map<String, dynamic>;
            _appendLog(
              'Synced work_order ${mutation.entityId}: action=${data['action']}',
            );
          },
        },
      ),
    );

    kit.qualityEngine.stream.listen((snap) {
      if (!mounted) return;
      setState(() => _snapshot = snap);
    });

    kit.db.watchPendingOutboxCount().listen((count) {
      if (!mounted) return;
      setState(() => _pendingCount = count);
    });

    if (!mounted) {
      await kit.dispose();
      return;
    }

    setState(() {
      _kit = kit;
      _snapshot = kit.qualityEngine.current;
    });
    _appendLog('ResilientNetworkKit initialized (in-memory demo mode).');
  }

  void _appendLog(String line) {
    if (!mounted) return;
    setState(() {
      _logs.insert(
        0,
        '[${DateTime.now().toIso8601String().substring(11, 19)}] $line',
      );
    });
  }

  Future<void> _enqueueOfflineWorkOrder() async {
    final kit = _kit;
    if (kit == null) return;
    final id = 'WO-${DateTime.now().millisecondsSinceEpoch % 10000}';
    await kit.enqueueOutboxMutation(
      mutationId: Ulid.next(),
      entityType: 'work_order',
      entityId: id,
      payloadBytes: Uint8List.fromList(
        utf8.encode(
            jsonEncode({'action': 'inspect', 'station': kit.stationId})),
      ),
      triggerDrain: false,
    );
    _appendLog('Queued $id locally into durable Outbox.');
  }

  Future<void> _drainOutbox() async {
    final kit = _kit;
    if (kit == null) return;
    final processed = await kit.outboxWorker.drainOnce();
    _appendLog('Outbox drainOnce completed: $processed mutation(s) synced.');
  }

  @override
  void dispose() {
    _kit?.dispose();
    super.dispose();
  }

  Widget _actionButton(String label, VoidCallback? onTap) {
    final enabled = onTap != null;
    return GestureDetector(
      onTap: onTap,
      child: Container(
        padding: const EdgeInsets.symmetric(horizontal: 14, vertical: 10),
        decoration: BoxDecoration(
          color: enabled ? const Color(0xFF006A60) : const Color(0xFFBDBDBD),
          borderRadius: BorderRadius.circular(8),
        ),
        child: Text(
          label,
          style: const TextStyle(color: Color(0xFFFFFFFF), fontSize: 13),
        ),
      ),
    );
  }

  @override
  Widget build(BuildContext context) {
    final tier = _snapshot?.tier ?? NetworkTier.l3Good;
    return Container(
      color: const Color(0xFFF6F8F7),
      padding: const EdgeInsets.all(20),
      child: SafeArea(
        child: Column(
          crossAxisAlignment: CrossAxisAlignment.stretch,
          children: [
            const Text(
              'resilient_network_kit Demo',
              style: TextStyle(
                color: Color(0xFF102A27),
                fontSize: 20,
                fontWeight: FontWeight.bold,
              ),
            ),
            const SizedBox(height: 12),
            Container(
              padding: const EdgeInsets.all(12),
              decoration: BoxDecoration(
                color: const Color(0xFFFFFFFF),
                borderRadius: BorderRadius.circular(8),
              ),
              child: Column(
                crossAxisAlignment: CrossAxisAlignment.start,
                children: [
                  Text(
                    'Network Tier: ${tier.code} (${tier.label})',
                    style: const TextStyle(
                      color: Color(0xFF102A27),
                      fontSize: 15,
                      fontWeight: FontWeight.w600,
                    ),
                  ),
                  const SizedBox(height: 4),
                  Text(
                    'Pending Outbox Mutations: $_pendingCount',
                    style:
                        const TextStyle(color: Color(0xFF455A64), fontSize: 13),
                  ),
                ],
              ),
            ),
            const SizedBox(height: 12),
            Wrap(
              spacing: 8,
              runSpacing: 8,
              children: [
                _actionButton(
                  'Enqueue Offline Mutation',
                  _kit == null ? null : _enqueueOfflineWorkOrder,
                ),
                _actionButton(
                  'Drain Outbox',
                  _kit == null ? null : _drainOutbox,
                ),
                _actionButton(
                  tier == NetworkTier.l0Offline
                      ? 'Restore L3 Good'
                      : 'Simulate L0 Offline',
                  _kit == null
                      ? null
                      : () => _kit!.qualityEngine.setManualOverride(
                            tier == NetworkTier.l0Offline
                                ? NetworkTier.l3Good
                                : NetworkTier.l0Offline,
                          ),
                ),
              ],
            ),
            const SizedBox(height: 16),
            const Text(
              'Event Log',
              style: TextStyle(
                color: Color(0xFF102A27),
                fontSize: 14,
                fontWeight: FontWeight.bold,
              ),
            ),
            const SizedBox(height: 8),
            Expanded(
              child: ListView.builder(
                itemCount: _logs.length,
                itemBuilder: (_, index) => Padding(
                  padding: const EdgeInsets.symmetric(vertical: 2),
                  child: Text(
                    _logs[index],
                    style:
                        const TextStyle(color: Color(0xFF37474F), fontSize: 12),
                  ),
                ),
              ),
            ),
          ],
        ),
      ),
    );
  }
}
