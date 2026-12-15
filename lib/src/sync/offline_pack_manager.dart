import 'dart:async';
import 'package:dio/dio.dart';

import '../network/edge_cloud_router.dart';
import '../network/qos_scheduler.dart';
import '../storage/app_database.dart';

class OfflinePackProgress {
  final String stationId;
  final String stage;
  final double progress; // 0.0 ~ 1.0
  final OfflinePackMeta? meta;

  const OfflinePackProgress({
    required this.stationId,
    required this.stage,
    required this.progress,
    this.meta,
  });
}

/// 进站离线工作包管理器（Pre-fetching Pack Sync）
///
/// 适用场景：运维出发前在集控室有良好 Wi-Fi/4G 时一键或静默下载，
/// 增量拉取当日场站风机台账 + 待办巡检工单 + 最近群聊消息 + SOP 应急手册（Zstd 字典压缩），
/// 进山零信号时 100% 与在线体验一致。
class OfflinePackManager {
  final FieldAppDatabase _db;
  final Dio _dio;
  final NetworkQoSScheduler _scheduler;
  final EdgeCloudRouter _router;

  OfflinePackManager({
    required FieldAppDatabase db,
    required Dio dio,
    required NetworkQoSScheduler scheduler,
    required EdgeCloudRouter router,
  })  : _db = db,
        _dio = dio,
        _scheduler = scheduler,
        _router = router;

  Future<OfflinePackMeta> downloadOrUpdatePack(
    String stationId, {
    bool forceFull = false,
    void Function(OfflinePackProgress)? onProgress,
  }) async {
    final existing = await _db.getOfflinePackMeta(stationId);
    final sinceVersion = forceFull ? 0 : (existing?.packVersion ?? 0);

    onProgress?.call(OfflinePackProgress(
      stationId: stationId,
      stage: '正在拉取 $stationId 增量离线工作包 (v>$sinceVersion)...',
      progress: 0.2,
    ));

    final resp = await _scheduler.enqueue<Response<dynamic>>(
      priority: RequestPriority.p1Foreground,
      dedupKey: 'offline_pack:$stationId:$sinceVersion',
      execute: () => _dio.get<dynamic>(
        '${_router.cloudBaseUrl}/v1/offline-pack/$stationId',
        queryParameters: {'since_version': sinceVersion},
        options: Options(extra: {'channel': 'cloud'}),
      ),
    );

    final data = resp.data as Map<String, dynamic>;
    onProgress?.call(OfflinePackProgress(
      stationId: stationId,
      stage: '正在写入本地 SQLite WAL 离线库...',
      progress: 0.65,
    ));

    final turbines = ((data['turbines'] as List<dynamic>?) ?? const [])
        .map((e) => TurbineEntity.fromMap(e as Map<String, dynamic>))
        .toList();
    await _db.upsertTurbines(turbines);

    final rawInspections = (data['inspections'] as List<dynamic>?) ?? const [];
    var skippedAnyInspectionDraft = false;
    for (final raw in rawInspections) {
      final m = raw as Map<String, dynamic>;
      final fields = (m['fields'] as Map<String, dynamic>)
          .map((k, v) => MapEntry(k, v.toString()));
      // 原子校验本地未同步草稿与版本单调性：不覆盖 PENDING/CONFLICT，且拒绝晚到的旧快照回退
      final applyResult =
          await _db.applyRemoteInspectionSnapshot(InspectionEntity(
        inspectionId: m['inspection_id'] as String,
        stationId: m['station_id'] as String,
        turbineId: m['turbine_id'] as String,
        baseVersion: (m['version'] as num).toInt(),
        fields: fields,
        serverBaselineFields: fields,
        syncStatus: 'SYNCED',
        updatedAt: (m['updated_at'] as num).toInt(),
      ));
      if (applyResult.skippedDueToLocalDraft) {
        skippedAnyInspectionDraft = true;
      }
    }

    final rawMsgs = (data['recent_messages'] as List<dynamic>?) ?? const [];
    if (rawMsgs.isNotEmpty) {
      final msgs = rawMsgs.map((e) {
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
      }).toList()
        ..sort((a, b) => (a.seq ?? 0).compareTo(b.seq ?? 0));

      final convId = 'conv:$stationId:ops_group';
      final localCursor = (await _db.getCursor('conv:$convId'))?.lastSeq ?? 0;
      // 仅将连续游标推进到从 localCursor 起严格无空洞覆盖的位置：
      // 若后端只返回尾部预览（如第 11..60 条），消息落盘供即时展示，但绝不跳过第 1..10 条！
      var contiguousSeq = localCursor;
      for (final m in msgs) {
        final s = m.seq ?? 0;
        if (s <= contiguousSeq) continue;
        if (s == contiguousSeq + 1) {
          contiguousSeq = s;
        } else {
          break;
        }
      }
      await _db.upsertSyncedMessages(
        msgs,
        convId: contiguousSeq > localCursor ? convId : null,
        nextSeq: contiguousSeq > localCursor ? contiguousSeq : null,
      );
    }

    final sopDocs =
        ((data['sop_documents'] as Map<String, dynamic>?) ?? const {})
            .map((k, v) => MapEntry(k, v.toString()));

    final rawPackVersion =
        (data['pack_version'] as num?)?.toInt() ?? sinceVersion;
    // 若因本地存在未结清草稿而跳过了任何远端工单，则不前推 packVersion，
    // 确保操作员撤销或合并本地草稿后下一次增量拉取仍能拿到被跳过的远端更新；
    // 同时对并发慢包保持 packVersion 单调不回退。
    final nextPackVersion = skippedAnyInspectionDraft
        ? sinceVersion
        : (rawPackVersion > sinceVersion ? rawPackVersion : sinceVersion);

    // 离线包盘点统计必须反映本机落库后的场站总留存数，而非仅最后一轮增量条数 (R21)
    final retainedTurbines = await _db.countTurbinesForStation(stationId);
    final retainedInspections = await _db.countInspectionsForStation(stationId);

    final meta = OfflinePackMeta(
      stationId: stationId,
      packVersion: nextPackVersion,
      turbineCount: retainedTurbines,
      inspectionCount: retainedInspections,
      updatedAt: DateTime.now().millisecondsSinceEpoch,
      sopDocuments:
          sopDocs.isNotEmpty ? sopDocs : (existing?.sopDocuments ?? const {}),
    );
    await _db.saveOfflinePackMeta(meta);

    onProgress?.call(OfflinePackProgress(
      stationId: stationId,
      stage: '离线工作包就绪 (v${meta.packVersion})',
      progress: 1.0,
      meta: meta,
    ));
    return meta;
  }
}
