import 'dart:convert';
import 'dart:typed_data';
import 'package:dio/dio.dart';
import 'package:flutter_test/flutter_test.dart';

import 'package:resilient_network_kit/resilient_network_kit.dart';

void main() {
  group('Outbox 拓扑依赖与字段级冲突合并单元测试', () {
    test('Outbox 严格遵循 depends_on_id 拓扑先后顺序执行', () async {
      final db = await FieldAppDatabase.openInMemory();
      final quality = NetworkQualityEngine();
      final scheduler = NetworkQoSScheduler(quality);
      final router = EdgeCloudRouter(cloudBaseUrl: 'http://127.0.0.1:8080');

      final now = DateTime.now().millisecondsSinceEpoch;
      // 子任务优先级更高(P0)，但依赖父任务(P1)，必须等父任务完成后才能执行
      await db.enqueueOutbox(OutboxMutationEntity(
        id: 'parent_insp',
        entityType: 'custom_step',
        entityId: 'insp_1',
        priority: 1,
        payloadBytes: Uint8List.fromList(utf8.encode('parent')),
        status: 'PENDING',
        retryCount: 0,
        nextRetryAt: now,
        createdAt: now,
      ));
      await db.enqueueOutbox(OutboxMutationEntity(
        id: 'child_photo',
        entityType: 'custom_step',
        entityId: 'photo_1',
        priority: 0,
        payloadBytes: Uint8List.fromList(utf8.encode('child')),
        dependsOnId: 'parent_insp',
        status: 'PENDING',
        retryCount: 0,
        nextRetryAt: now,
        createdAt: now + 1,
      ));

      final executionOrder = <String>[];
      final worker = OutboxSyncWorker(
        db: db,
        qualityEngine: quality,
        scheduler: scheduler,
        router: router,
        dio: Dio(),
        customExecutors: {
          'custom_step': (item) async => executionOrder.add(item.id),
        },
      );

      final done = await worker.drainOnce();
      expect(done, 2);
      expect(executionOrder, ['parent_insp', 'child_photo']);

      scheduler.dispose();
      router.dispose();
      quality.dispose();
      await db.close();
    });

    test('FieldPatchConflictResolver 计算最小字段差分并执行三方人工裁决合并', () {
      const resolver = FieldPatchConflictResolver();
      final baseline = {
        'gearbox_oil_level': 'NORMAL',
        'blade_visual_check': 'PENDING',
        'notes': 'init',
      };
      final local = {
        'gearbox_oil_level': 'LOW_WARNING', // 与远端同改产生冲突
        'blade_visual_check': 'PASS', // 仅本地改动，应自动保留
        'notes': 'init',
      };

      final patch = resolver.computeFieldPatch(
        serverBaseline: baseline,
        localEdited: local,
      );
      expect(patch.map((e) => e.fieldName).toSet(),
          {'gearbox_oil_level', 'blade_visual_check'});

      const conflict = ConflictReviewPayload(
        inspectionId: 'INSP-1',
        serverVersion: 3,
        serverFields: {
          'gearbox_oil_level': 'HIGH_TEMP',
          'blade_visual_check': 'PENDING',
          'notes': 'server_updated_note', // 仅远端改动，应自动保留
        },
        conflicts: [
          FieldConflictItem(
            fieldName: 'gearbox_oil_level',
            clientOldValue: 'NORMAL',
            clientNewValue: 'LOW_WARNING',
            serverValue: 'HIGH_TEMP',
            serverFieldVersion: 3,
          ),
        ],
      );

      final result = resolver.applyManualChoices(
        conflict: conflict,
        serverBaseline: baseline,
        localFields: local,
        decisions: const {'gearbox_oil_level': ConflictChoice.keepLocal},
      );

      expect(result.mergedFields['gearbox_oil_level'], 'LOW_WARNING');
      expect(result.mergedFields['blade_visual_check'], 'PASS');
      expect(result.mergedFields['notes'], 'server_updated_note');
      expect(result.resolvedChanges.length, 2);
    });
  });
}
