import 'dart:convert';
import 'dart:io';
import 'dart:typed_data';
import 'package:flutter_test/flutter_test.dart';
import 'package:resilient_network_kit/resilient_network_kit.dart';

void main() {
  test('ResilientNetworkKit 支持宿主注入域名、字典与自定义业务 Outbox 执行器', () async {
    final db = await FieldAppDatabase.openInMemory();
    final auth = AuthSessionManager(store: InMemorySecureStore());
    final executedOrders = <String>[];

    final dictFile = File('assets/dicts/field_v1.dict');
    final dictBytes = dictFile.existsSync() ? dictFile.readAsBytesSync() : null;

    final kit = await ResilientNetworkKit.initialize(
      ResilientNetworkConfig(
        cloudBaseUrl: 'https://msg-api.custom.example',
        uploadBaseUrl: 'https://upload.custom.example',
        edgeBaseUrl: 'https://edge.custom.internal:8443',
        stationId: 'ESS-DEMO-01',
        zstdDictBytes: dictBytes,
        customOutboxExecutors: {
          'custom_order': (mutation) async {
            final payload = jsonDecode(utf8.decode(mutation.payloadBytes))
                as Map<String, dynamic>;
            executedOrders.add('${mutation.entityId}:${payload['action']}');
          },
        },
        enableNativeHttpAdapter: false,
        enableWebSocket: false,
        autoStartBackground: false,
        overrideDb: db,
        overrideAuthManager: auth,
      ),
    );

    expect(kit.router.cloudBaseUrl, 'https://msg-api.custom.example');
    expect(kit.router.edgeBaseUrl, 'https://edge.custom.internal:8443');
    expect(kit.uploader.uploadBaseUrl, 'https://upload.custom.example');

    await kit.enqueueOutboxMutation(
      mutationId: Ulid.next(),
      entityType: 'custom_order',
      entityId: 'WO-9001',
      payloadBytes:
          Uint8List.fromList(utf8.encode(jsonEncode({'action': 'close'}))),
      triggerDrain: false,
    );

    final processed = await kit.outboxWorker.drainOnce();
    expect(processed, 1);
    expect(executedOrders, ['WO-9001:close']);
    expect(await db.watchPendingOutboxCount().first, 0);

    await kit.dispose();
  });
}
