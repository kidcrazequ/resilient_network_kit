import 'dart:async';
import 'dart:convert';
import 'package:dio/dio.dart';

import '../auth/auth_session_manager.dart';
import '../messaging/reconnect_policy.dart';
import '../messaging/resilient_message_engine.dart';
import '../network/edge_cloud_router.dart';
import '../network/network_quality_engine.dart';
import '../network/qos_scheduler.dart';
import '../protocol/field_proto_codec.dart';
import '../storage/app_database.dart';

typedef OutboxCustomExecutor = Future<void> Function(OutboxMutationEntity item);

/// 持久化 Outbox 拓扑依赖冲刷引擎
///
/// 核心保障：
/// 1. 严格遵守 depends_on_id 拓扑先后顺序（例如先建巡检单，再上传关联照片）；
/// 2. 按当前网络等级自动筛选可执行的最高优先级（L1 仅冲 P0/P1，L2 冲 P0~P2，L3 全冲）；
/// 3. 精准区分“可重试网络/5xx/429(尊重 Retry-After)”与“不可重试 400/403/409 业务冲突”；
/// 4. 发生 409 Conflict 时立即停止重试，将服务端冲突快照回写 inspections 表交由运维人工合并；
/// 5. 停留在场站边缘内网时也主动对账 EDGE_BUFFERED 回执，不强迫运维断开 Wi-Fi 才能解锁后续编辑；
/// 6. 严格按当前操作员身份过滤待发任务，杜绝切换账号后代提交他人离线草稿；
/// 7. 边缘路由连续 5xx/故障时自动反馈 EdgeCloudRouter 重探并回退云端。
class OutboxSyncWorker {
  final FieldAppDatabase _db;
  final NetworkQualityEngine _qualityEngine;
  final NetworkQoSScheduler _scheduler;
  final EdgeCloudRouter _router;
  final Dio _dio;
  final ResilientMessageEngine? _messageEngine;
  final AuthSessionManager? _authManager;
  final Map<String, OutboxCustomExecutor> _customExecutors;

  StreamSubscription<NetworkQualitySnapshot>? _tierSub;
  Timer? _pollTimer;
  bool _draining = false;
  int _receiptPollCounter = 0;

  OutboxSyncWorker({
    required FieldAppDatabase db,
    required NetworkQualityEngine qualityEngine,
    required NetworkQoSScheduler scheduler,
    required EdgeCloudRouter router,
    required Dio dio,
    ResilientMessageEngine? messageEngine,
    AuthSessionManager? authManager,
    Map<String, OutboxCustomExecutor>? customExecutors,
  })  : _db = db,
        _qualityEngine = qualityEngine,
        _scheduler = scheduler,
        _router = router,
        _dio = dio,
        _messageEngine = messageEngine,
        _authManager = authManager,
        _customExecutors = customExecutors ?? const {};

  void start({Duration pollInterval = const Duration(seconds: 3)}) {
    _tierSub ??= _qualityEngine.stream.listen((snap) {
      if (snap.tier != NetworkTier.l0Offline) {
        unawaited(drainOnce());
      }
    });
    _pollTimer ??= Timer.periodic(pollInterval, (_) => unawaited(drainOnce()));
  }

  void stop() {
    _pollTimer?.cancel();
    _pollTimer = null;
    _tierSub?.cancel();
    _tierSub = null;
  }

  /// 按当前网络等级与拓扑依赖冲刷一批就绪 Outbox 任务，返回本轮成功处理数
  Future<int> drainOnce() async {
    if (_draining) return 0;
    final tier = _qualityEngine.current.tier;
    if (tier == NetworkTier.l0Offline) return 0;

    final maxPriority = switch (tier) {
      NetworkTier.l0Offline => -1,
      NetworkTier.l1ExtremeWeak => RequestPriority.p1Foreground.level,
      NetworkTier.l2Weak => RequestPriority.p2Media.level,
      NetworkTier.l3Good => RequestPriority.p3Background.level,
    };

    _draining = true;
    var processed = 0;

    try {
      while (true) {
        final activeOwner =
            _authManager?.currentSession?.userId ?? _db.activeOwnerId;

        // 停留在场站内网边缘路由时，主动轮询 /v1/edge/receipts/{id} 结清已上云的 EDGE_BUFFERED 记录
        var reconciledOnEdge = 0;
        if (_router.current.mode == RouteMode.edgeLan) {
          reconciledOnEdge = await _reconcileEdgeReceipts(
            maxPriority: maxPriority,
            ownerId: activeOwner,
          );
          processed += reconciledOnEdge;
        }

        final nowMs = DateTime.now().millisecondsSinceEpoch;
        // 处于云端路由时，一并拉取先前边缘暂存（EDGE_BUFFERED）的记录向云端幂等对账结清
        final includeEdgeReconcile = _router.current.mode == RouteMode.cloud;
        final ready = await _db.fetchReadyOutbox(
          nowMs: nowMs,
          maxPriority: maxPriority,
          limit: 10,
          includeEdgeBuffered: includeEdgeReconcile,
          ownerId: activeOwner,
        );
        if (ready.isEmpty) {
          if (reconciledOnEdge > 0) continue;
          break;
        }

        var progressMadeInRound = reconciledOnEdge > 0;
        for (final item in ready) {
          if (_qualityEngine.current.tier == NetworkTier.l0Offline) break;
          if (_authManager != null &&
              _authManager.currentSession?.userId != activeOwner) {
            break;
          }
          // 消息若已在即时通道投递中，直接加入同一在途 Future 而不重复发帧
          if (item.entityType == 'message' &&
              _messageEngine != null &&
              _messageEngine.isDeliveryInFlight(item.entityId)) {
            try {
              final proto = SendMessageProto.decode(item.payloadBytes);
              final ack = await _messageEngine.deliverMessageNow(proto);
              _router.recordActiveRouteSuccess();
              if (!ack.edgeBuffered) {
                processed++;
                progressMadeInRound = true;
              }
            } on DioException catch (e) {
              await _handleDioError(item, e);
            } catch (e) {
              await _scheduleRetry(item, error: e.toString());
            }
            continue;
          }

          final claimed = await _db.tryClaimOutboxInFlight(item.id);
          if (!claimed) continue;

          try {
            final settled = await _executeMutation(item);
            _router.recordActiveRouteSuccess();
            if (settled) {
              processed++;
              progressMadeInRound = true;
            }
          } on DioException catch (e) {
            await _handleDioError(item, e);
          } catch (e) {
            await _scheduleRetry(item, error: e.toString());
          }
        }
        if (!progressMadeInRound) break;
      }
    } finally {
      _draining = false;
    }
    return processed;
  }

  /// 停留在边缘内网时查询边缘网关回执接口，结清已经成功上云或发生冲突的 EDGE_BUFFERED 任务
  Future<int> _reconcileEdgeReceipts({
    required int maxPriority,
    required String? ownerId,
  }) async {
    final buffered = await _db.getEdgeBufferedOutbox(
      maxPriority: maxPriority,
      limit: 20,
      ownerId: ownerId,
    );
    if (buffered.isEmpty) return 0;

    var reconciled = 0;
    for (final item in buffered) {
      if (_router.current.mode != RouteMode.edgeLan) break;
      if (_qualityEngine.current.tier == NetworkTier.l0Offline) break;
      try {
        final resp = await _scheduler.enqueue<Response<dynamic>>(
          priority: RequestPriority.p1Foreground,
          dedupKey: 'edge_receipt:${item.id}',
          execute: () => _dio.get<dynamic>(
            '${_router.current.activeBaseUrl}/v1/edge/receipts/${item.id}',
            options: Options(extra: {'channel': 'edge_lan'}),
          ),
        );
        final data = resp.data;
        if (data is! Map<String, dynamic>) continue;
        _router.recordActiveRouteSuccess();

        final status = data['status']?.toString() ?? '';
        if (status == 'SYNCED') {
          if (item.entityType == 'inspection') {
            final respInspId = data['inspection_id']?.toString();
            final cloudVersion = (data['cloud_version'] as num?)?.toInt() ?? 0;
            final rawFields = data['fields'];
            // 严格核验完整中心回执证据：必须包含匹配的工单号、正版本号和权威字段，缺项绝不结清 (R01)
            if (respInspId == null ||
                respInspId != item.entityId ||
                cloudVersion <= 0 ||
                rawFields is! Map<String, dynamic>) {
              await _db.bumpOutboxNextRetryAt(
                item.id,
                DateTime.now().millisecondsSinceEpoch + (++_receiptPollCounter),
              );
              continue;
            }
            final serverFields =
                rawFields.map((k, v) => MapEntry(k, v.toString()));
            final updatedAt = (data['updated_at'] as num?)?.toInt() ??
                DateTime.now().millisecondsSinceEpoch;
            await _db.completeInspectionOutboxAck(
              outboxId: item.id,
              inspectionId: item.entityId,
              serverVersion: cloudVersion,
              serverFields: serverFields,
              updatedAt: updatedAt,
            );
            reconciled++;
          } else if (item.entityType == 'message') {
            // 兼容网关 cloud_seq 与 seq 字段，必须收到正序号才允许结清 (R18)
            final seq =
                ((data['cloud_seq'] ?? data['seq']) as num?)?.toInt() ?? 0;
            if (seq <= 0) {
              await _db.bumpOutboxNextRetryAt(
                item.id,
                DateTime.now().millisecondsSinceEpoch + (++_receiptPollCounter),
              );
              continue;
            }
            final srvId = data['server_msg_id']?.toString();
            await _db.markMessageAcked(
              clientMsgId: item.entityId,
              serverMsgId: (srvId != null && srvId.isNotEmpty)
                  ? srvId
                  : 'cloud_${item.id}',
              seq: seq,
            );
            reconciled++;
          }
        } else if (status == 'CONFLICT_REVIEW' &&
            item.entityType == 'inspection') {
          final conflictObj = data['conflict'];
          final conflictJson = conflictObj == null
              ? '{}'
              : (conflictObj is String ? conflictObj : jsonEncode(conflictObj));
          await _db.markInspectionConflict(
            outboxId: item.id,
            inspectionId: item.entityId,
            ownerId: item.ownerId,
            conflictPayloadJson: conflictJson,
            lastError: 'EDGE_RELAY_409_CONFLICT_REVIEW',
          );
          reconciled++;
        } else {
          // 仍处于网关缓冲中：推进轮询时间戳，确保前 20 条未结清时公平轮转到后续已完成记录 (R10)
          await _db.bumpOutboxNextRetryAt(
            item.id,
            DateTime.now().millisecondsSinceEpoch + (++_receiptPollCounter),
          );
        }
      } on DioException catch (e) {
        final code = e.response?.statusCode;
        if (code == null || code >= 500) {
          await _router.recordActiveRouteFailure();
          if (_router.current.mode != RouteMode.edgeLan) break;
        }
      } catch (_) {}
    }
    return reconciled;
  }

  /// 执行一条 Outbox 变更；返回 true 表示已获云端最终确认并结清，false 表示仅边缘暂存待后续云端对账。
  Future<bool> _executeMutation(OutboxMutationEntity item) async {
    final custom = _customExecutors[item.entityType];
    if (custom != null) {
      await custom(item);
      await _db.deleteOutbox(item.id);
      return true;
    }

    switch (item.entityType) {
      case 'message':
        final proto = SendMessageProto.decode(item.payloadBytes);
        if (_messageEngine != null) {
          final ack = await _messageEngine.deliverMessageNow(proto);
          final isEdgeCustody = ack.edgeBuffered ||
              (ack.seq <= 0 && ack.serverMsgId.startsWith('edge_'));
          return !isEdgeCustody;
        } else {
          final resp = await _dio.post<dynamic>(
            '${_router.current.activeBaseUrl}/v1/msg/send',
            data: proto.encode(),
            options: Options(
              headers: {
                'Idempotency-Key': proto.clientMsgId,
                'Content-Type': 'application/x-protobuf',
                'Accept': 'application/x-protobuf',
              },
            ),
          );
          final isEdge =
              resp.data is Map && (resp.data as Map)['edge_buffered'] == true;
          if (isEdge) {
            await _db.markMessageEdgeBuffered(
              clientMsgId: proto.clientMsgId,
              serverMsgId:
                  ((resp.data as Map)['server_msg_id'] ?? 'edge').toString(),
            );
            return false;
          }
          await _db.deleteOutbox(item.id);
          return true;
        }
      case 'inspection':
        final body =
            jsonDecode(utf8.decode(item.payloadBytes)) as Map<String, dynamic>;
        final inspectionId = item.entityId;
        final resp = await _scheduler.enqueue<Response<dynamic>>(
          priority: RequestPriority.p1Foreground,
          dedupKey: 'outbox_insp:${item.id}',
          execute: () => _dio.patch<dynamic>(
            '${_router.current.activeBaseUrl}/v1/inspections/$inspectionId',
            data: body,
            options: Options(
              headers: {'Idempotency-Key': item.id},
              extra: {'channel': _router.current.mode.code},
            ),
          ),
        );
        final data = resp.data as Map<String, dynamic>;
        // 边缘暂存尚未获得云端最终版本：保留跟踪记录并将工单标为 EDGE_BUFFERED，绝不静默删任务
        if (data['edge_buffered'] == true) {
          await _db.markInspectionEdgeBuffered(
            outboxId: item.id,
            inspectionId: inspectionId,
          );
          return false;
        }
        final respInspId = data['inspection_id']?.toString();
        final cloudVersion = (data['version'] as num?)?.toInt() ?? 0;
        final rawFields = data['fields'];
        if (respInspId != null &&
            respInspId.isNotEmpty &&
            respInspId != inspectionId) {
          throw StateError(
              'Inspection ack mismatch: expected $inspectionId, got $respInspId');
        }
        if (cloudVersion <= 0 || rawFields is! Map<String, dynamic>) {
          throw StateError(
              'Incomplete inspection ack for $inspectionId: version=$cloudVersion');
        }
        // 云端最终确认：在单事务中删除当前任务、推进服务端基线，若有更新草稿则保留新输入与 PENDING 状态
        final serverFields = rawFields.map((k, v) => MapEntry(k, v.toString()));
        await _db.completeInspectionOutboxAck(
          outboxId: item.id,
          inspectionId: inspectionId,
          serverVersion: cloudVersion,
          serverFields: serverFields,
          updatedAt: (data['updated_at'] as num?)?.toInt() ??
              DateTime.now().millisecondsSinceEpoch,
        );
        return true;
      default:
        throw UnsupportedError(
            'Unknown outbox entity_type: ${item.entityType}');
    }
  }

  Future<void> _handleDioError(
      OutboxMutationEntity item, DioException err) async {
    final status = err.response?.statusCode;

    // 边缘网关连续 5xx 或不可达时通知路由器重探，不依赖 OS 切网也能及时回退健康云端
    if (_router.current.mode == RouteMode.edgeLan &&
        (status == null || status >= 500)) {
      await _router.recordActiveRouteFailure();
    }

    // 1. 409 字段级并发冲突：绝不盲目重试，立刻写入该操作者草稿 CONFLICT_REVIEW 供人工合并
    if (status == 409 && item.entityType == 'inspection') {
      final respData = err.response?.data;
      final conflictJson = respData is String ? respData : jsonEncode(respData);
      await _db.markInspectionConflict(
        outboxId: item.id,
        inspectionId: item.entityId,
        ownerId: item.ownerId,
        conflictPayloadJson: conflictJson,
        lastError: 'HTTP 409 CONFLICT_REVIEW',
      );
      return;
    }

    // 2. 401 认证失效/续期服务暂时不可用：绝不标为永久失败，保留在 WAIT_NET 待同账号重新登录后自动补交 (R07)
    if (status == 401) {
      await _scheduleRetry(
        item,
        error: 'AUTH_RENEWAL_REQUIRED_401',
      );
      return;
    }

    // 3. 400 / 403 / 404 等不可重试业务错误：终止死循环重试并标红告警
    if (status != null &&
        status >= 400 &&
        status < 500 &&
        status != 408 &&
        status != 429) {
      await _db.updateOutboxState(
        id: item.id,
        status: 'FAILED_FATAL',
        lastError: 'Non-retryable HTTP $status',
      );
      if (item.entityType == 'message') {
        await _db.updateMessageState(
            item.entityId, MessageSendState.failedManual);
      }
      return;
    }

    // 3. 429 Too Many Requests：优先尊重服务端 Retry-After 响应头
    Duration? serverRetryAfter;
    if (status == 429) {
      final header = err.response?.headers.value('retry-after');
      final secs = int.tryParse(header ?? '');
      if (secs != null && secs > 0) {
        serverRetryAfter = Duration(seconds: secs);
      }
    }

    // 4. 网络中断 / 超时 / 5xx：保留在 Outbox 中等待网络或指数退避续传
    await _scheduleRetry(
      item,
      error: 'HTTP ${status ?? err.type.name}',
      forcedDelay: serverRetryAfter,
    );
  }

  Future<void> _scheduleRetry(
    OutboxMutationEntity item, {
    required String error,
    Duration? forcedDelay,
  }) async {
    final policy = ReconnectPolicy(
      baseDelay: const Duration(seconds: 2),
      maxDelay: const Duration(seconds: 60),
    );
    var delay = forcedDelay ?? policy.nextDelay();
    for (var i = 0; i < item.retryCount; i++) {
      delay = forcedDelay ?? policy.nextDelay();
    }
    final nextAt = DateTime.now().millisecondsSinceEpoch + delay.inMilliseconds;
    await _db.updateOutboxState(
      id: item.id,
      status: 'WAIT_NET',
      retryCount: item.retryCount + 1,
      nextRetryAt: nextAt,
      lastError: error,
    );
    if (item.entityType == 'message') {
      await _db.updateMessageState(item.entityId, MessageSendState.queued);
    }
  }
}
