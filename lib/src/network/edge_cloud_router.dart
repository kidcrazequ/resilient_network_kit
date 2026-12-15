import 'dart:async';
import 'package:dio/dio.dart';
import 'network_quality_engine.dart';

enum RouteMode {
  edgeLan('edge_lan', '场站内网边缘节点(毫秒级)'),
  cloud('cloud', '云端公网(HTTP/3)');

  const RouteMode(this.code, this.label);
  final String code;
  final String label;
}

class ActiveRouteState {
  final RouteMode mode;
  final String activeBaseUrl;
  final String? edgeStationId;
  final int lastProbeRttMs;
  final bool reachable;

  const ActiveRouteState({
    required this.mode,
    required this.activeBaseUrl,
    this.edgeStationId,
    required this.lastProbeRttMs,
    this.reachable = true,
  });
}

typedef EndpointProber = Future<({bool ok, String? stationId, int rttMs})>
    Function(
  String baseUrl,
  Duration timeout,
);

/// 端-边-云双活智能路由（Edge-First Local Relay）
///
/// 适用场景：风电场站公网 4G/5G 极差，但升压站/集控楼/运维车具备场站局域网边缘同步网关。
/// 工作方式：
/// 1. 维护 [场站边缘内网地址, 公网云端地址] 双端点；
/// 2. 以 300ms 极短超时主动探活边缘节点 `/health`；
/// 3. 一旦命中，立刻将巡检提交与弱网消息切至局域网边缘网关缓冲（大媒体分片仍走独立上传域 uploadBaseUrl）；
/// 4. 驶离局域网覆盖区或边缘连续失败/不可达时，自动重探并秒级回落公网云端。
class EdgeCloudRouter {
  final String cloudBaseUrl;
  final String? edgeBaseUrl;
  final String? expectedStationId;
  final Duration edgeProbeTimeout;
  final EndpointProber _prober;
  final NetworkQualityEngine? _qualityEngine;

  final StreamController<ActiveRouteState> _controller =
      StreamController<ActiveRouteState>.broadcast();

  late ActiveRouteState _state;
  int _consecutiveEdgeFailures = 0;
  int _edgeBusinessBlockedUntilMs = 0;

  EdgeCloudRouter({
    required this.cloudBaseUrl,
    this.edgeBaseUrl,
    this.expectedStationId,
    this.edgeProbeTimeout = const Duration(milliseconds: 300),
    EndpointProber? prober,
    NetworkQualityEngine? qualityEngine,
  })  : _prober = prober ?? _defaultHttpProber,
        _qualityEngine = qualityEngine {
    _state = ActiveRouteState(
      mode: RouteMode.cloud,
      activeBaseUrl: cloudBaseUrl,
      lastProbeRttMs: 0,
    );
  }

  ActiveRouteState get current => _state;
  Stream<ActiveRouteState> get stream => _controller.stream;

  /// 执行一次端-边-云路由探测（建议在启动、网络切换、前台切回时调用）
  /// 探测成功时同步上报 NetworkQualityEngine，使纯 HTTP 模式也能从 L0 离线状态即时恢复。
  Future<ActiveRouteState> probeAndSelect() async {
    final nowMs = DateTime.now().millisecondsSinceEpoch;
    final edgeBusinessBlocked = nowMs < _edgeBusinessBlockedUntilMs;
    if (!edgeBusinessBlocked &&
        edgeBaseUrl != null &&
        edgeBaseUrl!.isNotEmpty) {
      final edgeResult = await _prober(edgeBaseUrl!, edgeProbeTimeout);
      final stationMatches = expectedStationId == null ||
          expectedStationId!.isEmpty ||
          edgeResult.stationId == null ||
          edgeResult.stationId!.isEmpty ||
          edgeResult.stationId == expectedStationId;
      if (edgeResult.ok && stationMatches) {
        _consecutiveEdgeFailures = 0;
        _state = ActiveRouteState(
          mode: RouteMode.edgeLan,
          activeBaseUrl: edgeBaseUrl!,
          edgeStationId: edgeResult.stationId,
          lastProbeRttMs: edgeResult.rttMs,
          reachable: true,
        );
        _qualityEngine?.recordSample(
          success: true,
          rttMs: edgeResult.rttMs.toDouble(),
        );
        _emit();
        return _state;
      }
    }

    final cloudResult = await _prober(cloudBaseUrl, const Duration(seconds: 3));
    _consecutiveEdgeFailures = 0;
    _state = ActiveRouteState(
      mode: RouteMode.cloud,
      activeBaseUrl: cloudBaseUrl,
      lastProbeRttMs: cloudResult.rttMs,
      reachable: cloudResult.ok,
    );
    if (cloudResult.ok) {
      _qualityEngine?.recordSample(
        success: true,
        rttMs: cloudResult.rttMs.toDouble(),
      );
    }
    _emit();
    return _state;
  }

  /// 当前如果是边缘路由且业务请求成功，清零连续失败计数并解除熔断
  void recordActiveRouteSuccess() {
    if (_state.mode == RouteMode.edgeLan) {
      _consecutiveEdgeFailures = 0;
      _edgeBusinessBlockedUntilMs = 0;
    }
  }

  /// 边缘路由业务请求连续遇到 5xx / 不可达时计数并在达到阈值后检查云端可用性：
  /// 即使边缘 `/health` 心跳仍返回 200，只要业务写入连续失败且云端健康，也会触发业务熔断并切回云端 (R09)。
  Future<ActiveRouteState> recordActiveRouteFailure({
    int threshold = 2,
    Duration cooldown = const Duration(seconds: 30),
  }) async {
    if (_state.mode != RouteMode.edgeLan) return _state;
    _consecutiveEdgeFailures++;
    if (_consecutiveEdgeFailures >= threshold) {
      _consecutiveEdgeFailures = 0;
      final cloudResult =
          await _prober(cloudBaseUrl, const Duration(seconds: 3));
      if (cloudResult.ok) {
        _edgeBusinessBlockedUntilMs =
            DateTime.now().millisecondsSinceEpoch + cooldown.inMilliseconds;
        _state = ActiveRouteState(
          mode: RouteMode.cloud,
          activeBaseUrl: cloudBaseUrl,
          lastProbeRttMs: cloudResult.rttMs,
          reachable: true,
        );
        _qualityEngine?.recordSample(
          success: true,
          rttMs: cloudResult.rttMs.toDouble(),
        );
        _emit();
        return _state;
      }
      return probeAndSelect();
    }
    return _state;
  }

  /// 当前如果是边缘路由但突发失败，立即降级回公网云端
  void fallbackToCloud() {
    _consecutiveEdgeFailures = 0;
    if (_state.mode == RouteMode.cloud) return;
    _state = ActiveRouteState(
      mode: RouteMode.cloud,
      activeBaseUrl: cloudBaseUrl,
      lastProbeRttMs: _state.lastProbeRttMs,
    );
    _emit();
  }

  void _emit() {
    if (!_controller.isClosed) _controller.add(_state);
  }

  void dispose() {
    _controller.close();
  }

  static Future<({bool ok, String? stationId, int rttMs})> _defaultHttpProber(
    String baseUrl,
    Duration timeout,
  ) async {
    final sw = Stopwatch()..start();
    final dio = Dio(BaseOptions(
      baseUrl: baseUrl,
      connectTimeout: timeout,
      receiveTimeout: timeout,
    ));
    try {
      final resp = await dio.get<Map<String, dynamic>>('/health');
      sw.stop();
      if (resp.statusCode == 200) {
        return (
          ok: true,
          stationId: resp.data?['station_id']?.toString(),
          rttMs: sw.elapsedMilliseconds,
        );
      }
    } catch (_) {
      sw.stop();
    } finally {
      dio.close(force: true);
    }
    return (ok: false, stationId: null, rttMs: sw.elapsedMilliseconds);
  }
}
