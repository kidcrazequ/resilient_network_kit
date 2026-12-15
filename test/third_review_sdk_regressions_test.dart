import 'dart:convert';
import 'dart:io';
import 'dart:typed_data';

import 'package:crypto/crypto.dart' as crypto;
import 'package:dio/dio.dart';
import 'package:flutter_test/flutter_test.dart';
import 'package:resilient_network_kit/resilient_network_kit.dart';

AuthSession _session(String id, {int? expiresAtMs}) => AuthSession(
      userId: id,
      displayName: id,
      allowedStationIds: const ['WF-GANSU-01'],
      accessToken: 'tok-$id',
      refreshToken: 'ref-$id',
      accessExpiresAtMs:
          expiresAtMs ?? (DateTime.now().millisecondsSinceEpoch + 300000),
      offlineGraceUntilMs: DateTime.now().millisecondsSinceEpoch + 900000,
    );

void main() {
  group('第三轮代码审查 SDK 核心回归测试 (R02/R03/R07/R09/R10/R12/R15/R19/R21)', () {
    test('R02：中间无冲突回执绝不得静默 rebase 后续存在远端并发改动的字段', () async {
      final db = await FieldAppDatabase.openInMemory();
      addTearDown(db.close);
      db.setActiveOwnerId('op_a');

      const baseFields = {'notes': 'A', 'gearbox_oil_level': '1'};
      await db.saveInspectionWithOutboxAtomic(
        inspection: const InspectionEntity(
          inspectionId: 'ORD-R02',
          stationId: 'WF-GANSU-01',
          turbineId: 'T1',
          baseVersion: 1,
          fields: {'notes': 'B', 'gearbox_oil_level': '1'},
          serverBaselineFields: baseFields,
          syncStatus: 'PENDING',
          updatedAt: 1,
          draftOwnerId: 'op_a',
        ),
        outbox: OutboxMutationEntity(
          id: 'm1',
          entityType: 'inspection',
          entityId: 'ORD-R02',
          priority: 1,
          payloadBytes: Uint8List.fromList(utf8.encode(jsonEncode({
            'idempotency_key': 'm1',
            'inspection_id': 'ORD-R02',
            'station_id': 'WF-GANSU-01',
            'turbine_id': 'T1',
            'base_version': 1,
            'changes': [
              {'field_name': 'notes', 'old_value': 'A', 'new_value': 'B'}
            ],
          }))),
          status: 'PENDING',
          retryCount: 0,
          nextRetryAt: 0,
          createdAt: 1,
          ownerId: 'op_a',
        ),
      );

      await db.saveInspectionWithOutboxAtomic(
        inspection: const InspectionEntity(
          inspectionId: 'ORD-R02',
          stationId: 'WF-GANSU-01',
          turbineId: 'T1',
          baseVersion: 1,
          fields: {'notes': 'B', 'gearbox_oil_level': '2'},
          serverBaselineFields: baseFields,
          syncStatus: 'PENDING',
          updatedAt: 2,
          draftOwnerId: 'op_a',
        ),
        outbox: OutboxMutationEntity(
          id: 'm2',
          entityType: 'inspection',
          entityId: 'ORD-R02',
          priority: 1,
          payloadBytes: Uint8List.fromList(utf8.encode(jsonEncode({
            'idempotency_key': 'm2',
            'inspection_id': 'ORD-R02',
            'station_id': 'WF-GANSU-01',
            'turbine_id': 'T1',
            'base_version': 1,
            'changes': [
              {
                'field_name': 'gearbox_oil_level',
                'old_value': '1',
                'new_value': '2'
              }
            ],
          }))),
          dependsOnId: 'm1',
          status: 'PENDING',
          retryCount: 0,
          nextRetryAt: 0,
          createdAt: 2,
          ownerId: 'op_a',
        ),
      );

      // 同事已在云端将 gearbox_oil_level 改为 3，m1 (notes) 成功后回执带回最新云端快照
      await db.completeInspectionOutboxAck(
        outboxId: 'm1',
        inspectionId: 'ORD-R02',
        serverVersion: 3,
        serverFields: const {'notes': 'B', 'gearbox_oil_level': '3'},
        updatedAt: 3,
      );

      // m2 的 base_version 绝不能被抬高到 3，且须打上 rebase_locked 标记保留 409 冲突检测机会
      final remaining = await db.getActiveOutboxForEntity(
        entityType: 'inspection',
        entityId: 'ORD-R02',
        ownerId: 'op_a',
      );
      expect(remaining.length, 1);
      final payload = jsonDecode(utf8.decode(remaining.single.payloadBytes))
          as Map<String, dynamic>;
      expect(payload['base_version'], 1);
      expect(payload['rebase_locked'], true);
    });

    test('R03 & R15：切换账号后工单草稿、未发布消息与媒体续传均严格按账号隔离', () async {
      final db = await FieldAppDatabase.openInMemory();
      addTearDown(db.close);
      db.setActiveOwnerId('op_a');

      // 先预置服务端同步快照 ORD-R03，再由账号 A 写入工单草稿、未发消息与本地媒体传输
      await db.upsertInspection(const InspectionEntity(
        inspectionId: 'ORD-R03',
        stationId: 'WF-GANSU-01',
        turbineId: 'T1',
        baseVersion: 1,
        fields: {'notes': 'server-v1'},
        serverBaselineFields: {'notes': 'server-v1'},
        syncStatus: 'SYNCED',
        updatedAt: 1,
      ));
      await db.saveInspectionWithOutboxAtomic(
        inspection: const InspectionEntity(
          inspectionId: 'ORD-R03',
          stationId: 'WF-GANSU-01',
          turbineId: 'T1',
          baseVersion: 1,
          fields: {'notes': 'draft-a'},
          serverBaselineFields: {'notes': 'server-v1'},
          syncStatus: 'PENDING',
          updatedAt: 10,
          draftOwnerId: 'op_a',
        ),
        outbox: OutboxMutationEntity(
          id: 'out-a',
          entityType: 'inspection',
          entityId: 'ORD-R03',
          priority: 1,
          payloadBytes: Uint8List.fromList([1]),
          status: 'PENDING',
          retryCount: 0,
          nextRetryAt: 0,
          createdAt: 10,
          ownerId: 'op_a',
        ),
      );
      await db.saveLocalMessageWithOutbox(
        message: const MessageEntity(
          clientMsgId: 'msg-queued-a',
          convId: 'conv:WF-GANSU-01:ops_group',
          senderId: 'op_a',
          msgType: 1,
          content: 'private-local-draft',
          sendState: MessageSendState.queued,
          createdAt: 10,
        ),
        outbox: OutboxMutationEntity(
          id: 'msg-queued-a',
          entityType: 'message',
          entityId: 'msg-queued-a',
          priority: 0,
          payloadBytes: Uint8List.fromList([1]),
          status: 'PENDING',
          retryCount: 0,
          nextRetryAt: 0,
          createdAt: 10,
          ownerId: 'op_a',
        ),
      );
      await db.upsertMediaTransfer(const MediaTransferEntity(
        transferId: 'tx-a',
        sha256: 'sha-a',
        localPath: '/tmp/a.jpg',
        totalBytes: 100,
        chunkSize: 64,
        totalChunks: 2,
        uploadedChunks: {},
        status: 'UPLOADING',
        updatedAt: 10,
      ));

      // 切换至账号 B：看不到 A 的草稿、未发布消息和待传媒体
      db.setActiveOwnerId('op_b');
      final inspAsB = await db.getInspection('ORD-R03');
      expect(inspAsB!.fields['notes'], 'server-v1');
      expect(inspAsB.syncStatus, 'SYNCED');
      expect(
        await db.getActiveOutboxForEntity(
          entityType: 'inspection',
          entityId: 'ORD-R03',
          ownerId: 'op_b',
        ),
        isEmpty,
      );
      expect(await db.getMessagesOnce('conv:WF-GANSU-01:ops_group'), isEmpty);
      expect(await db.getIncompleteMediaTransfers(), isEmpty);

      // 切回账号 A：所有本地草稿与待传任务完整保留
      db.setActiveOwnerId('op_a');
      final inspAsA = await db.getInspection('ORD-R03');
      expect(inspAsA!.fields['notes'], 'draft-a');
      expect(inspAsA.syncStatus, 'PENDING');
      expect(
          (await db.getMessagesOnce('conv:WF-GANSU-01:ops_group')).length, 1);
      expect((await db.getIncompleteMediaTransfers()).length, 1);
    });

    test('R07：HTTP 401 转 WAIT_NET 保留草稿并在重登录后自动恢复提交', () async {
      final auth = AuthSessionManager(store: InMemorySecureStore());
      await auth.setSession(_session('op_a', expiresAtMs: 0));
      var authed = false;
      var writes = 0;

      final kit = await ResilientNetworkKit.initialize(
        ResilientNetworkConfig(
          cloudBaseUrl: 'http://127.0.0.1:9',
          uploadBaseUrl: 'http://127.0.0.1:9',
          stationId: 'WF-GANSU-01',
          zstdDictAsset: null,
          enableNativeHttpAdapter: false,
          enableWebSocket: false,
          autoStartBackground: false,
          overrideDb: await FieldAppDatabase.openInMemory(),
          overrideAuthManager: auth,
        ),
      );
      addTearDown(kit.dispose);

      kit.apiDio.interceptors.add(
        InterceptorsWrapper(
          onRequest: (o, h) {
            if (!authed) {
              h.reject(
                DioException(
                  requestOptions: o,
                  type: DioExceptionType.badResponse,
                  response: Response<dynamic>(
                      requestOptions: o, statusCode: 401, data: const {}),
                ),
              );
              return;
            }
            writes++;
            h.resolve(
              Response<dynamic>(
                requestOptions: o,
                statusCode: 200,
                data: const {
                  'inspection_id': 'ORD-R07',
                  'version': 2,
                  'fields': {'notes': 'ok'},
                },
              ),
            );
          },
        ),
      );

      await kit.db.saveInspectionWithOutboxAtomic(
        inspection: const InspectionEntity(
          inspectionId: 'ORD-R07',
          stationId: 'WF-GANSU-01',
          turbineId: 'T1',
          baseVersion: 1,
          fields: {'notes': 'ok'},
          serverBaselineFields: {'notes': 'old'},
          syncStatus: 'PENDING',
          updatedAt: 1,
          draftOwnerId: 'op_a',
        ),
        outbox: OutboxMutationEntity(
          id: 'out-r07',
          entityType: 'inspection',
          entityId: 'ORD-R07',
          priority: 1,
          payloadBytes: Uint8List.fromList(utf8.encode(jsonEncode({
            'idempotency_key': 'out-r07',
            'inspection_id': 'ORD-R07',
            'station_id': 'WF-GANSU-01',
            'turbine_id': 'T1',
            'base_version': 1,
            'changes': [
              {'field_name': 'notes', 'old_value': 'old', 'new_value': 'ok'}
            ],
          }))),
          status: 'PENDING',
          retryCount: 0,
          nextRetryAt: 0,
          createdAt: 1,
          ownerId: 'op_a',
        ),
      );

      await kit.outboxWorker.drainOnce();
      final items = await kit.db.watchOutboxItems().first;
      expect(items.single.status, 'WAIT_NET');

      authed = true;
      await auth.setSession(_session('op_a'));
      await kit.db.customStatement(
          "UPDATE outbox_mutations SET next_retry_at=0 WHERE id='out-r07'");
      await kit.outboxWorker.drainOnce();
      expect(writes, 1);
      expect((await kit.db.getInspection('ORD-R07'))!.syncStatus, 'SYNCED');
    });

    test('R09：边缘 /health 为 200 但业务写失败时熔断边缘业务路径并切换云端', () async {
      final router = EdgeCloudRouter(
        cloudBaseUrl: 'http://cloud.local',
        edgeBaseUrl: 'http://edge.local',
        expectedStationId: 'WF-GANSU-01',
        prober: (baseUrl, _) async {
          if (baseUrl.startsWith('http://edge.local')) {
            return (ok: true, stationId: 'WF-GANSU-01', rttMs: 5);
          }
          return (ok: true, stationId: null, rttMs: 25);
        },
      );
      addTearDown(router.dispose);

      expect((await router.probeAndSelect()).mode, RouteMode.edgeLan);
      await router.recordActiveRouteFailure();
      final switched = await router.recordActiveRouteFailure();
      expect(switched.mode, RouteMode.cloud);
      // 熔断冷却期内即使再次 probeAndSelect 也不回切故障边缘
      expect((await router.probeAndSelect()).mode, RouteMode.cloud);
    });

    test('R10 & R12：超 20 条 EDGE_BUFFERED 公平轮转不饿死，风机快照单调不回退', () async {
      final db = await FieldAppDatabase.openInMemory();
      addTearDown(db.close);
      db.setActiveOwnerId('op_a');

      // R12: 拒绝用旧版本覆写新版本风机快照
      await db.upsertTurbines(const [
        TurbineEntity(
          turbineId: 'T1',
          stationId: 'WF-GANSU-01',
          name: 'new',
          status: 'running',
          activePowerKw: 100,
          windSpeedMs: 5,
          version: 2,
          updatedAt: 200,
        ),
      ]);
      await db.upsertTurbines(const [
        TurbineEntity(
          turbineId: 'T1',
          stationId: 'WF-GANSU-01',
          name: 'old',
          status: 'offline',
          activePowerKw: 0,
          windSpeedMs: 1,
          version: 1,
          updatedAt: 100,
        ),
      ]);
      final t = (await db.watchTurbines('WF-GANSU-01').first).single;
      expect(t.version, 2);
      expect(t.name, 'new');

      // R10: 写入 21 条 EDGE_BUFFERED，前 20 条拨后 next_retry_at 后第 21 条进入下一轮轮询窗口
      for (var i = 0; i < 21; i++) {
        final id = 'eb-$i';
        await db.saveLocalMessageWithOutbox(
          message: MessageEntity(
            clientMsgId: id,
            convId: 'conv:WF-GANSU-01:ops_group',
            senderId: 'op_a',
            msgType: 1,
            content: id,
            sendState: MessageSendState.edgeBuffered,
            createdAt: i,
          ),
          outbox: OutboxMutationEntity(
            id: id,
            entityType: 'message',
            entityId: id,
            priority: 0,
            payloadBytes: Uint8List(0),
            status: 'EDGE_BUFFERED',
            retryCount: 0,
            nextRetryAt: 0,
            createdAt: i,
            ownerId: 'op_a',
          ),
        );
      }
      final firstBatch = await db.getEdgeBufferedOutbox(limit: 20);
      expect(firstBatch.length, 20);
      expect(firstBatch.any((e) => e.id == 'eb-20'), isFalse);
      for (final e in firstBatch) {
        await db.bumpOutboxNextRetryAt(e.id, 100000);
      }
      final secondBatch = await db.getEdgeBufferedOutbox(limit: 20);
      expect(secondBatch.first.id, 'eb-20');
    });

    test('R19：两个独立逻辑 transferId 并发上传同字节图片共享物理分片且各自完成落盘', () async {
      final db = await FieldAppDatabase.openInMemory();
      addTearDown(db.close);
      db.setActiveOwnerId('op_a');

      final tmp = await Directory.systemTemp.createTemp('sdk-r19-');
      addTearDown(() => tmp.delete(recursive: true));
      final bytes = Uint8List.fromList(List<int>.generate(256, (i) => i));
      final sha = crypto.sha256.convert(bytes).toString();
      final f1 = await File('${tmp.path}/p1.bin').writeAsBytes(bytes);
      final f2 = await File('${tmp.path}/p2.bin').writeAsBytes(bytes);

      var putCount = 0;
      final dio = Dio();
      dio.interceptors.add(
        InterceptorsWrapper(
          onRequest: (o, h) async {
            if (o.path.endsWith('/v1/media/init')) {
              h.resolve(Response<dynamic>(
                requestOptions: o,
                statusCode: 200,
                data: {
                  'instant_hit': false,
                  'upload_id': 'up-shared',
                  'chunk_size': 65536,
                  'total_chunks': 1,
                  'uploaded_chunks': <int>[],
                },
              ));
            } else if (o.method == 'PUT') {
              putCount++;
              await Future<void>.delayed(const Duration(milliseconds: 25));
              h.resolve(Response<dynamic>(
                requestOptions: o,
                statusCode: 200,
                data: const {'ok': true},
              ));
            } else if (o.path.endsWith('/complete')) {
              h.resolve(Response<dynamic>(
                requestOptions: o,
                statusCode: 200,
                data: {'file_url': '/v1/media/blobs/$sha', 'sha256': sha},
              ));
            } else {
              h.reject(DioException(requestOptions: o));
            }
          },
        ),
      );

      final qe = NetworkQualityEngine();
      final qos = NetworkQoSScheduler(qe);
      final uploader = ChunkedResumableUploader(
        uploadDio: dio,
        db: db,
        qualityEngine: qe,
        scheduler: qos,
        uploadBaseUrl: 'http://upload.local',
      );
      final results = await Future.wait([
        uploader.uploadFile(f1, existingTransferId: 'tx-1'),
        uploader.uploadFile(f2, existingTransferId: 'tx-2'),
      ]);

      expect(putCount, 1);
      expect(results[0].transferId, 'tx-1');
      expect(results[1].transferId, 'tx-2');
      expect((await db.getMediaTransfer('tx-1'))!.status, 'COMPLETED');
      expect((await db.getMediaTransfer('tx-2'))!.status, 'COMPLETED');
    });

    test('R21：OfflinePackMeta 在增量更新后统计本机留存总量而非单次增量条数', () async {
      final db = await FieldAppDatabase.openInMemory();
      addTearDown(db.close);
      final dio = Dio();
      var call = 0;
      dio.interceptors.add(
        InterceptorsWrapper(
          onRequest: (o, h) {
            call++;
            if (call == 1) {
              h.resolve(Response<dynamic>(
                requestOptions: o,
                statusCode: 200,
                data: {
                  'station_id': 'WF-GANSU-01',
                  'pack_version': 1,
                  'turbines': [
                    {
                      'turbine_id': 'T1',
                      'station_id': 'WF-GANSU-01',
                      'name': 'T1',
                      'status': 'running',
                      'active_power_kw': 10,
                      'wind_speed_ms': 5,
                      'version': 1,
                      'updated_at': 1,
                    }
                  ],
                  'inspections': [
                    {
                      'inspection_id': 'I1',
                      'station_id': 'WF-GANSU-01',
                      'turbine_id': 'T1',
                      'version': 1,
                      'fields': {'notes': 'a'},
                      'updated_at': 1,
                    },
                    {
                      'inspection_id': 'I2',
                      'station_id': 'WF-GANSU-01',
                      'turbine_id': 'T1',
                      'version': 1,
                      'fields': {'notes': 'b'},
                      'updated_at': 1,
                    },
                  ],
                },
              ));
            } else {
              h.resolve(Response<dynamic>(
                requestOptions: o,
                statusCode: 200,
                data: {
                  'station_id': 'WF-GANSU-01',
                  'pack_version': 2,
                  'turbines': const <Map<String, dynamic>>[],
                  'inspections': [
                    {
                      'inspection_id': 'I3',
                      'station_id': 'WF-GANSU-01',
                      'turbine_id': 'T1',
                      'version': 2,
                      'fields': {'notes': 'c'},
                      'updated_at': 2,
                    },
                  ],
                },
              ));
            }
          },
        ),
      );

      final router = EdgeCloudRouter(
        cloudBaseUrl: 'http://cloud.local',
        prober: (_, __) async => (ok: true, stationId: null, rttMs: 10),
      );
      addTearDown(router.dispose);
      final qe = NetworkQualityEngine();
      final mgr = OfflinePackManager(
        dio: dio,
        db: db,
        scheduler: NetworkQoSScheduler(qe),
        router: router,
      );

      final m1 = await mgr.downloadOrUpdatePack('WF-GANSU-01');
      expect(m1.turbineCount, 1);
      expect(m1.inspectionCount, 2);

      final m2 = await mgr.downloadOrUpdatePack('WF-GANSU-01');
      expect(m2.turbineCount, 1);
      expect(m2.inspectionCount, 3);
    });

    test('R14：forceFull 全量重拉快照可补齐历史设备且严格保留私有草稿与待发任务', () async {
      final db = await FieldAppDatabase.openInMemory();
      addTearDown(db.close);
      db.setActiveOwnerId('op_a');

      // 预置已同步游标=50 与账号 A 的未提交私有工单草稿
      await db.upsertCursor(
          scopeKey: 'station:WF-GANSU-01:turbines', lastSeq: 50);
      await db.upsertCursor(
          scopeKey: 'station:WF-GANSU-01:inspections', lastSeq: 50);
      await db.saveOfflinePackMeta(const OfflinePackMeta(
        stationId: 'WF-GANSU-01',
        packVersion: 50,
        turbineCount: 1,
        inspectionCount: 1,
        sopDocuments: {},
        updatedAt: 1,
      ));
      await db.upsertInspection(const InspectionEntity(
        inspectionId: 'ORD-DRAFT',
        stationId: 'WF-GANSU-01',
        turbineId: 'T1',
        baseVersion: 1,
        fields: {'notes': 'server-v1'},
        serverBaselineFields: {'notes': 'server-v1'},
        syncStatus: 'SYNCED',
        updatedAt: 1,
      ));
      await db.saveInspectionWithOutboxAtomic(
        inspection: const InspectionEntity(
          inspectionId: 'ORD-DRAFT',
          stationId: 'WF-GANSU-01',
          turbineId: 'T1',
          baseVersion: 1,
          fields: {'notes': 'my-unsent-draft'},
          serverBaselineFields: {'notes': 'server-v1'},
          syncStatus: 'PENDING',
          updatedAt: 2,
          draftOwnerId: 'op_a',
        ),
        outbox: OutboxMutationEntity(
          id: 'out-draft-r14',
          entityType: 'inspection',
          entityId: 'ORD-DRAFT',
          priority: 1,
          payloadBytes: Uint8List.fromList([1]),
          status: 'PENDING',
          retryCount: 0,
          nextRetryAt: 0,
          createdAt: 2,
          ownerId: 'op_a',
        ),
      );

      final seenSince = <int>[];
      final dio = Dio();
      dio.interceptors.add(
        InterceptorsWrapper(
          onRequest: (o, h) {
            if (o.path.contains('/v1/offline-pack/')) {
              seenSince
                  .add((o.queryParameters['since_version'] as num).toInt());
              h.resolve(Response<dynamic>(
                requestOptions: o,
                statusCode: 200,
                data: {
                  'station_id': 'WF-GANSU-01',
                  'pack_version': 51,
                  'turbines': [
                    {
                      'turbine_id': 'T-MISSED',
                      'station_id': 'WF-GANSU-01',
                      'name': 'missed-unit',
                      'status': 'ok',
                      'active_power_kw': 10,
                      'wind_speed_ms': 4,
                      'version': 1,
                      'updated_at': 10,
                    },
                  ],
                  'inspections': [
                    {
                      'inspection_id': 'ORD-DRAFT',
                      'station_id': 'WF-GANSU-01',
                      'turbine_id': 'T1',
                      'version': 2,
                      'fields': {'notes': 'server-v2'},
                      'updated_at': 10,
                    },
                  ],
                },
              ));
            } else if (o.path.endsWith('/v1/bff/bootstrap')) {
              final body = o.data as Map<String, dynamic>;
              seenSince.add((body['since_version'] as num).toInt());
              h.resolve(Response<dynamic>(
                requestOptions: o,
                statusCode: 200,
                data: {
                  'station_id': 'WF-GANSU-01',
                  'pack_version': 52,
                  'turbines_etag': 'etag-52',
                  'turbines': [
                    {
                      'turbine_id': 'T-MISSED-BOOT',
                      'station_id': 'WF-GANSU-01',
                      'name': 'missed-boot',
                      'status': 'ok',
                      'active_power_kw': 20,
                      'wind_speed_ms': 5,
                      'version': 2,
                      'updated_at': 20,
                    },
                  ],
                  'inspections': const <Map<String, dynamic>>[],
                  'conversations': const <String, dynamic>{},
                },
              ));
            } else {
              h.reject(DioException(requestOptions: o));
            }
          },
        ),
      );

      final router = EdgeCloudRouter(
        cloudBaseUrl: 'http://cloud.local',
        prober: (_, __) async => (ok: true, stationId: null, rttMs: 10),
      );
      addTearDown(router.dispose);
      final qe = NetworkQualityEngine();
      final scheduler = NetworkQoSScheduler(qe);

      final packMgr = OfflinePackManager(
          dio: dio, db: db, scheduler: scheduler, router: router);
      final bootSvc = BootstrapSyncService(
        db: db,
        apiDio: dio,
        qualityEngine: qe,
        scheduler: scheduler,
        router: router,
      );

      await packMgr.downloadOrUpdatePack('WF-GANSU-01', forceFull: true);
      final ok = await bootSvc.syncStationBootstrap(
        stationId: 'WF-GANSU-01',
        convIds: const [],
        forceFull: true,
      );
      expect(ok, isTrue);
      expect(seenSince, [0, 0]);

      final turbines = await db.watchTurbines('WF-GANSU-01').first;
      expect(turbines.map((t) => t.turbineId).toSet(),
          containsAll(['T-MISSED', 'T-MISSED-BOOT']));

      // 私有草稿与待发任务在全量快照重建后仍完整保留
      final insp = await db.getInspection('ORD-DRAFT');
      expect(insp!.fields['notes'], 'my-unsent-draft');
      expect(insp.syncStatus, 'PENDING');
      final pending = await db.getActiveOutboxForEntity(
        entityType: 'inspection',
        entityId: 'ORD-DRAFT',
        ownerId: 'op_a',
      );
      expect(pending.length, 1);
    });
  });
}
