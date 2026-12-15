import 'package:dio/dio.dart';

import '../network/edge_cloud_router.dart';
import '../network/network_quality_engine.dart';
import '../network/qos_scheduler.dart';
import '../storage/app_database.dart';

/// 1-RTT 聚合首屏引导同步服务（调用 POST /v1/bff/bootstrap）
///
/// 弱网下 RTT 是最昂贵的资源：冷启动、切场站或恢复信号时，
/// 用单个往返一次性拉回风机增量台账与各会话缺失消息，替代多个串/并行微服务瀑布流请求。
class BootstrapSyncService {
  final FieldAppDatabase _db;
  final Dio _apiDio;
  final NetworkQualityEngine _qualityEngine;
  final NetworkQoSScheduler _scheduler;
  final EdgeCloudRouter _router;

  const BootstrapSyncService({
    required FieldAppDatabase db,
    required Dio apiDio,
    required NetworkQualityEngine qualityEngine,
    required NetworkQoSScheduler scheduler,
    required EdgeCloudRouter router,
  })  : _db = db,
        _apiDio = apiDio,
        _qualityEngine = qualityEngine,
        _scheduler = scheduler,
        _router = router;

  Future<bool> syncStationBootstrap({
    required String stationId,
    required List<String> convIds,
    bool forceFull = false,
  }) async {
    if (_qualityEngine.current.tier == NetworkTier.l0Offline) return false;

    final turbineScope = 'station:$stationId:turbines';
    final inspectionScope = 'station:$stationId:inspections';
    final turbineCursor = await _db.getCursor(turbineScope);
    final inspectionCursor = await _db.getCursor(inspectionScope);
    final tSeq = turbineCursor?.lastSeq ?? 0;
    final iSeq = inspectionCursor?.lastSeq ?? 0;
    final sinceVersion = forceFull ? 0 : (tSeq < iSeq ? tSeq : iSeq);

    final convCursors = <String, int>{};
    for (final cid in convIds) {
      final c = await _db.getCursor('conv:$cid');
      convCursors[cid] = c?.lastSeq ?? 0;
    }

    try {
      final resp = await _scheduler.enqueue<Response<dynamic>>(
        priority: RequestPriority.p1Foreground,
        dedupKey: 'bff_bootstrap:$stationId:$sinceVersion',
        execute: () => _apiDio.post<dynamic>(
          '${_router.cloudBaseUrl}/v1/bff/bootstrap',
          data: {
            'station_id': stationId,
            'since_version': sinceVersion,
            'conv_cursors': convCursors,
          },
          options: Options(extra: {'channel': 'cloud'}),
        ),
      );

      final data = resp.data as Map<String, dynamic>;
      final serverPackVersion = (data['pack_version'] as num?)?.toInt();

      final turbines = ((data['turbines'] as List<dynamic>?) ?? const [])
          .map((e) => TurbineEntity.fromMap(e as Map<String, dynamic>))
          .toList();
      if (turbines.isNotEmpty) {
        await _db.upsertTurbines(turbines);
        final maxVer = turbines.fold<int>(
          tSeq,
          (acc, t) => t.version > acc ? t.version : acc,
        );
        final nextTurbineSeq =
            (serverPackVersion != null && serverPackVersion > maxVer)
                ? serverPackVersion
                : maxVer;
        await _db.upsertCursor(
          scopeKey: turbineScope,
          lastSeq: nextTurbineSeq,
          etag: data['turbines_etag']?.toString(),
        );
      } else if (serverPackVersion != null && serverPackVersion > tSeq) {
        await _db.upsertCursor(
          scopeKey: turbineScope,
          lastSeq: serverPackVersion,
          etag: data['turbines_etag']?.toString(),
        );
      }

      // 同步工单增量：原子保护本地未结清草稿与版本单调性；若因本地草稿跳过了远端更新，则不提前推进工单游标
      final rawInspections =
          (data['inspections'] as List<dynamic>?) ?? const [];
      var maxInspVer = iSeq;
      var skippedAnyInspectionDraft = false;
      for (final raw in rawInspections) {
        final m = raw as Map<String, dynamic>;
        final inspId = m['inspection_id'] as String;
        final ver = (m['version'] as num).toInt();
        if (ver > maxInspVer) maxInspVer = ver;
        final fields = (m['fields'] as Map<String, dynamic>)
            .map((k, v) => MapEntry(k, v.toString()));
        final applyResult =
            await _db.applyRemoteInspectionSnapshot(InspectionEntity(
          inspectionId: inspId,
          stationId: m['station_id'] as String,
          turbineId: m['turbine_id'] as String,
          baseVersion: ver,
          fields: fields,
          serverBaselineFields: fields,
          syncStatus: 'SYNCED',
          updatedAt: (m['updated_at'] as num).toInt(),
        ));
        if (applyResult.skippedDueToLocalDraft) {
          skippedAnyInspectionDraft = true;
        }
      }
      final nextInspSeq =
          (serverPackVersion != null && serverPackVersion > maxInspVer)
              ? serverPackVersion
              : maxInspVer;
      if (!skippedAnyInspectionDraft && nextInspSeq > iSeq) {
        await _db.upsertCursor(scopeKey: inspectionScope, lastSeq: nextInspSeq);
      }

      final convMap =
          (data['conversations'] as Map<String, dynamic>?) ?? const {};
      for (final entry in convMap.entries) {
        final cid = entry.key;
        final page = entry.value as Map<String, dynamic>;
        final rawItems = (page['items'] as List<dynamic>?) ?? const [];
        final msgs = rawItems.map((e) {
          final m = e as Map<String, dynamic>;
          return MessageEntity(
            clientMsgId: m['client_msg_id'] as String,
            serverMsgId: m['server_msg_id'] as String?,
            convId: m['conv_id'] as String,
            seq: (m['seq'] as num?)?.toInt(),
            senderId: m['sender_id'] as String,
            msgType: (m['msg_type'] as num).toInt(),
            content: m['content'] as String,
            sendState: MessageSendState.sentAck,
            createdAt: (m['created_at'] as num).toInt(),
          );
        }).toList();
        await _db.upsertSyncedMessages(
          msgs,
          convId: cid,
          nextSeq: (page['next_seq'] as num?)?.toInt(),
        );
      }
      return true;
    } catch (_) {
      return false;
    }
  }
}
