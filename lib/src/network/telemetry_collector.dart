import 'dart:async';
import 'package:dio/dio.dart';
import '../storage/app_database.dart';
import '../utils/ulid.dart';
import 'network_quality_engine.dart';
import 'qos_scheduler.dart';

/// 端上全链路网络遥测采集器（弱网热力图数据源）
///
/// 策略：
/// 1. 经由 BatchCoalescer 将短窗口内的高频遥测合并写入本地 SQLite，减少磁盘刷写次数；
/// 2. 仅在 L3 正常网络时以 P3 后台优先级定时批量压缩回传服务端，绝不在弱网下抢占带宽！
class TelemetryCollector {
  final FieldAppDatabase _db;
  final String deviceId;

  late final BatchCoalescer<({String id, Map<String, dynamic> payload})>
      _coalescer;
  Timer? _autoFlushTimer;

  TelemetryCollector({
    required FieldAppDatabase db,
    required this.deviceId,
  }) : _db = db {
    _coalescer = BatchCoalescer(
      window: const Duration(milliseconds: 600),
      maxBatchSize: 20,
      onFlush: (batch) async {
        for (final item in batch) {
          await _db.insertTelemetryEvent(item.id, item.payload);
        }
      },
    );
  }

  Future<void> record({
    required String stationId,
    required String endpoint,
    required String protocol,
    required String channel,
    required String networkTier,
    required int totalMs,
    int dnsMs = 0,
    int connectMs = 0,
    int tlsMs = 0,
    int ttfbMs = 0,
    int payloadBytes = 0,
    required bool success,
    int retryCount = 0,
    String errorCode = '',
  }) async {
    if (endpoint.contains('/v1/telemetry/')) return;
    final id = Ulid.next();
    _coalescer.add((
      id: id,
      payload: {
        'event_id': id,
        'station_id': stationId,
        'device_id': deviceId,
        'endpoint': endpoint,
        'protocol': protocol,
        'channel': channel,
        'network_tier': networkTier,
        'dns_ms': dnsMs,
        'connect_ms': connectMs,
        'tls_ms': tlsMs,
        'ttfb_ms': ttfbMs, // 未单独测得首字节时保留 0，不把总耗时伪装为 TTFB
        'total_ms': totalMs,
        'payload_bytes': payloadBytes,
        'success': success,
        'retry_count': retryCount,
        'error_code': errorCode,
        'recorded_at': DateTime.now().millisecondsSinceEpoch,
      },
    ));
  }

  void startAutoFlush({
    required Dio dio,
    required NetworkQualityEngine qualityEngine,
    required NetworkQoSScheduler scheduler,
    Duration interval = const Duration(seconds: 60),
  }) {
    _autoFlushTimer?.cancel();
    _autoFlushTimer = Timer.periodic(interval, (_) {
      if (qualityEngine.current.tier == NetworkTier.l3Good) {
        unawaited(
          scheduler
              .enqueue<int>(
                priority: RequestPriority.p3Background,
                dedupKey: 'telemetry_flush',
                failFastWhenBlocked: true,
                execute: () =>
                    flushIfGoodNetwork(dio: dio, qualityEngine: qualityEngine),
              )
              .catchError((_) => 0),
        );
      }
    });
  }

  /// 仅在 L3 正常网络时冲刷遥测批次；诊断失败绝不抛出未捕获异常，保留本地缓冲待重试。
  Future<int> flushIfGoodNetwork({
    required Dio dio,
    required NetworkQualityEngine qualityEngine,
    int batchSize = 50,
  }) async {
    try {
      await _coalescer.flushNow();
      if (qualityEngine.current.tier != NetworkTier.l3Good) {
        return 0;
      }
      final batch = await _db.fetchTelemetryBatch(limit: batchSize);
      if (batch.isEmpty) return 0;

      await dio.post<dynamic>(
        '/v1/telemetry/batch',
        data: {'events': batch},
        options: Options(extra: {'channel': 'cloud'}),
      );
      final ids = batch.map((e) => e['event_id'] as String).toList();
      await _db.deleteTelemetryEvents(ids);
      return ids.length;
    } catch (_) {
      return 0;
    }
  }

  void dispose() {
    _autoFlushTimer?.cancel();
    _coalescer.dispose();
  }
}
