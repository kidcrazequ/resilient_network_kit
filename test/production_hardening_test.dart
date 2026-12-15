import 'dart:convert';
import 'dart:io';
import 'dart:typed_data';
import 'package:flutter_test/flutter_test.dart';

import 'package:resilient_network_kit/resilient_network_kit.dart';

void main() {
  group('生产级安全、自愈、FTS5 与容量治理单元测试', () {
    test(
        'AuthSessionManager：256-bit SQLCipher 密钥托管、RBAC 越权防护与 401 SingleFlight 并发去重续期',
        () async {
      final store = InMemorySecureStore();
      var refreshCalls = 0;

      final auth = AuthSessionManager(
        store: store,
        tokenRefresher: (refreshToken) async {
          refreshCalls++;
          await Future<void>.delayed(const Duration(milliseconds: 40));
          final now = DateTime.now().millisecondsSinceEpoch;
          return AuthSession(
            userId: 'op_1001',
            displayName: '张工',
            allowedStationIds: const ['WF-GANSU-01'],
            accessToken: 'jwt_new_$refreshCalls',
            refreshToken: 'ref_new',
            accessExpiresAtMs: now + 3600 * 1000,
            offlineGraceUntilMs: now + 7 * 86400 * 1000,
          );
        },
      );

      final dbKey1 = await auth.getOrCreateDatabaseKey();
      final dbKey2 = await auth.getOrCreateDatabaseKey();
      expect(dbKey1.length, 64); // 256-bit hex
      expect(dbKey2, dbKey1);

      final now = DateTime.now().millisecondsSinceEpoch;
      await auth.setSession(AuthSession(
        userId: 'op_1001',
        displayName: '张工',
        allowedStationIds: const ['WF-GANSU-01'],
        accessToken: 'jwt_expired',
        refreshToken: 'ref_old',
        accessExpiresAtMs: now - 1000, // 已过期
        offlineGraceUntilMs: now + 7 * 86400 * 1000,
      ));

      // RBAC 校验：允许授权场站，拒绝越权场站
      expect(
          () => auth.assertStationAuthorized('WF-GANSU-01'), returnsNormally);
      expect(
          () => auth.assertStationAuthorized('WF-MENGXI-99'), throwsStateError);

      // 5 个并发请求同时触发 Token 续期，SingleFlight 必须只发 1 次物理 refresh 请求
      final tokens = await Future.wait(
          List.generate(5, (_) => auth.getValidAccessToken()));
      expect(refreshCalls, 1);
      expect(tokens, everyElement('jwt_new_1'));
      auth.dispose();
    });

    test('Outbox 强杀崩溃自愈：滞留 IN_FLIGHT 任务重启后自动复位 PENDING 并可被捞起', () async {
      final db = await FieldAppDatabase.openInMemory();
      final now = DateTime.now().millisecondsSinceEpoch;

      await db.enqueueOutbox(OutboxMutationEntity(
        id: 'crashed_task_1',
        entityType: 'message',
        entityId: 'm1',
        priority: 0,
        payloadBytes: Uint8List.fromList(utf8.encode('x')),
        status: 'IN_FLIGHT',
        retryCount: 0,
        nextRetryAt: now,
        createdAt: now,
      ));

      // 自愈前不会被 fetchReadyOutbox 捞起
      expect(
          (await db.fetchReadyOutbox(nowMs: now + 1000, maxPriority: 3)).length,
          0);

      // 模拟 App 重启执行崩溃恢复
      final recovered = await db.recoverCrashedInFlightMutations();
      expect(recovered, 1);

      final ready =
          await db.fetchReadyOutbox(nowMs: now + 1000, maxPriority: 3);
      expect(ready.length, 1);
      expect(ready.first.id, 'crashed_task_1');
      expect(ready.first.status, 'PENDING');
      await db.close();
    });

    test('FTS5 Trigram 全文索引真匹配（>=3 字符走 MATCH 倒排索引）', () async {
      final db = await FieldAppDatabase.openInMemory();
      final now = DateTime.now().millisecondsSinceEpoch;
      await db.upsertTurbines([
        TurbineEntity(
          turbineId: 'WF-GANSU-01-WTG-001',
          stationId: 'WF-GANSU-01',
          name: '#01号 6.25MW风机',
          status: 'RUNNING',
          activePowerKw: 5200,
          windSpeedMs: 9.5,
          version: 1,
          updatedAt: now,
        ),
        TurbineEntity(
          turbineId: 'WF-GANSU-01-WTG-002',
          stationId: 'WF-GANSU-01',
          name: '#02号 变桨故障风机',
          status: 'FAULT',
          activePowerKw: 0,
          windSpeedMs: 10.1,
          version: 1,
          updatedAt: now,
        ),
      ]);

      final byChinese =
          await db.watchTurbines('WF-GANSU-01', keyword: '变桨故障').first;
      expect(byChinese.length, 1);
      expect(byChinese.first.turbineId, 'WF-GANSU-01-WTG-002');

      final byStatus =
          await db.watchTurbines('WF-GANSU-01', keyword: 'FAULT').first;
      expect(byStatus.length, 1);
      expect(byStatus.first.turbineId, 'WF-GANSU-01-WTG-002');
      await db.close();
    });

    test('StorageGovernanceService：LRU 淘汰超限旧图且严格保护未完成续传文件，同时裁剪超限遥测', () async {
      final db = await FieldAppDatabase.openInMemory();
      final tempDir = await Directory.systemTemp.createTemp('field_gov_test_');
      try {
        final protectedFile = File('${tempDir.path}/pending_photo.webp')
          ..writeAsBytesSync(List<int>.filled(6000, 1));
        final oldCacheFile = File('${tempDir.path}/old_done_photo.webp')
          ..writeAsBytesSync(List<int>.filled(6000, 2));

        // 标记 pending_photo 正在续传中（必须受保护！）
        await db.upsertMediaTransfer(MediaTransferEntity(
          transferId: 't1',
          sha256: 'abc',
          localPath: protectedFile.path,
          totalBytes: 6000,
          chunkSize: 1024,
          totalChunks: 6,
          uploadedChunks: const {0, 1},
          status: 'UPLOADING',
          updatedAt: DateTime.now().millisecondsSinceEpoch,
        ));

        for (var i = 0; i < 15; i++) {
          await db.insertTelemetryEvent('ev_$i', {'event_id': 'ev_$i'});
        }

        final gov = StorageGovernanceService(
          db: db,
          maxMediaCacheBytes: 1000, // 极小上限触发 LRU 淘汰
          maxTelemetryRows: 5,
        );
        final report = await gov.runGovernance(mediaCacheDir: tempDir);

        expect(protectedFile.existsSync(), isTrue); // 待续传文件绝不误删
        expect(oldCacheFile.existsSync(), isFalse); // 超限旧图被 LRU 淘汰
        expect(report.removedMediaFiles, 1);
        expect(report.prunedTelemetryRows, 10);
        expect((await db.fetchTelemetryBatch(limit: 100)).length, 5);
      } finally {
        await tempDir.delete(recursive: true);
        await db.close();
      }
    });
  });
}
