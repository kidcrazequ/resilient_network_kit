import 'dart:async';
import 'dart:collection';

enum NetworkTier {
  l0Offline,
  l1ExtremeWeak,
  l2Weak,
  l3Good;

  String get code => switch (this) {
        NetworkTier.l0Offline => 'L0',
        NetworkTier.l1ExtremeWeak => 'L1',
        NetworkTier.l2Weak => 'L2',
        NetworkTier.l3Good => 'L3',
      };

  String get label => switch (this) {
        NetworkTier.l0Offline => '离线/黑洞',
        NetworkTier.l1ExtremeWeak => '极弱网(求生模式)',
        NetworkTier.l2Weak => '一般弱网',
        NetworkTier.l3Good => '网络良好',
      };
}

class NetworkQualitySnapshot {
  final NetworkTier tier;
  final double ewmaRttMs;
  final double failureRate;
  final double estimatedUplinkBps;
  final int consecutiveFailures;
  final bool isManualOverride;

  const NetworkQualitySnapshot({
    required this.tier,
    required this.ewmaRttMs,
    required this.failureRate,
    required this.estimatedUplinkBps,
    required this.consecutiveFailures,
    this.isManualOverride = false,
  });
}

class _ProbeSample {
  final bool success;
  final double? rttMs;
  final double? uplinkBps;

  const _ProbeSample({required this.success, this.rttMs, this.uplinkBps});
}

/// 智能网络感知大脑（不盲信 connectivity_plus，基于真实请求指标动态分级）
///
/// 核心算法：
/// 1. EWMA_RTT = 0.3 * RTT_t + 0.7 * EWMA_{t-1}
/// 2. 近 10 次请求窗口失败率 + 连续失败数（连续 3 次建连失败直接判定 L0 黑洞）
/// 3. 估算上行有效吞吐率（上行 < 30KB/s 立即切 L1 熔断图片保护文字）
/// 4. 滞回防抖（Hysteresis）：降级敏感（连续 2 次触发），升级保守（连续 3 次达标才恢复）
class NetworkQualityEngine {
  static const int _windowSize = 10;
  static const double _alpha = 0.3;

  final Queue<_ProbeSample> _window = Queue();
  final StreamController<NetworkQualitySnapshot> _controller =
      StreamController<NetworkQualitySnapshot>.broadcast();

  NetworkTier _currentTier = NetworkTier.l3Good;
  NetworkTier? _manualOverride;
  double _ewmaRttMs = 120.0;
  double _estimatedUplinkBps = 256 * 1024.0;
  int _lastUplinkSampleAtMs = 0;
  int _goodSmallSamplesSinceUplink = 0;
  int _consecutiveFailures = 0;

  NetworkTier? _pendingCandidate;
  int _candidateStreak = 0;

  NetworkQualitySnapshot get current => NetworkQualitySnapshot(
        tier: _manualOverride ?? _currentTier,
        ewmaRttMs: _ewmaRttMs,
        failureRate: _computeFailureRate(),
        estimatedUplinkBps: _estimatedUplinkBps,
        consecutiveFailures: _consecutiveFailures,
        isManualOverride: _manualOverride != null,
      );

  Stream<NetworkQualitySnapshot> get stream => _controller.stream;

  /// 仅供弱网诊断面板演练：手动锁定网络等级（传 null 解除锁定）
  void setManualOverride(NetworkTier? tier) {
    _manualOverride = tier;
    _emit();
  }

  /// 系统报告彻底无网（飞行模式/无蜂窝无WiFi）时立刻置 L0
  void markOsOffline() {
    _currentTier = NetworkTier.l0Offline;
    _consecutiveFailures = 3;
    _pendingCandidate = null;
    _candidateStreak = 0;
    _emit();
  }

  /// 网络接口切换（如塔筒出舱切 5G / 连上场站 Wi-Fi）时淘汰旧带宽估计，避免历史慢上传永久锁死 L1
  void onNetworkInterfaceChanged() {
    _estimatedUplinkBps = 128 * 1024.0;
    _lastUplinkSampleAtMs = 0;
    _goodSmallSamplesSinceUplink = 0;
    _consecutiveFailures = 0;
    _pendingCandidate = null;
    _candidateStreak = 0;
  }

  /// 记录一次真实请求/探活结果（被动采样，零额外开销）
  void recordSample({
    required bool success,
    double? rttMs,
    int? uploadedBytes,
    int? uploadDurationMs,
  }) {
    final nowMs = DateTime.now().millisecondsSinceEpoch;
    double? sampleUplinkBps;
    if (success &&
        uploadedBytes != null &&
        uploadedBytes >= 1024 &&
        uploadDurationMs != null &&
        uploadDurationMs > 0) {
      sampleUplinkBps = (uploadedBytes * 1000.0) / uploadDurationMs;
      _estimatedUplinkBps =
          _alpha * sampleUplinkBps + (1 - _alpha) * _estimatedUplinkBps;
      _lastUplinkSampleAtMs = nowMs;
      _goodSmallSamplesSinceUplink = 0;
    }

    if (success) {
      _consecutiveFailures = 0;
      if (rttMs != null && rttMs >= 0) {
        _ewmaRttMs = _alpha * rttMs + (1 - _alpha) * _ewmaRttMs;
      }
      // 历史慢上传把上行锁在 L1 后，媒体自身已被暂停不会再产出大包样本；
      // 若持续观测到低延迟成功小包或旧带宽样本过期（>60s），平滑放宽至可探测基线以重新评估上行能力。
      if (sampleUplinkBps == null && (rttMs == null || rttMs < 400.0)) {
        _goodSmallSamplesSinceUplink++;
        final uplinkExpired = _lastUplinkSampleAtMs > 0 &&
            (nowMs - _lastUplinkSampleAtMs) > 60000;
        if (_estimatedUplinkBps < 30 * 1024.0 &&
            (_goodSmallSamplesSinceUplink >= 10 || uplinkExpired)) {
          _estimatedUplinkBps = 64 * 1024.0;
          _goodSmallSamplesSinceUplink = 0;
        }
      }
    } else {
      _consecutiveFailures++;
      _goodSmallSamplesSinceUplink = 0;
    }

    _window.addLast(_ProbeSample(
      success: success,
      rttMs: rttMs,
      uplinkBps: sampleUplinkBps,
    ));
    while (_window.length > _windowSize) {
      _window.removeFirst();
    }

    final rawTarget = _evaluateRawTier();
    _applyWithHysteresis(rawTarget);
  }

  double _computeFailureRate() {
    if (_window.isEmpty) return 0.0;
    final fails = _window.where((e) => !e.success).length;
    return fails / _window.length;
  }

  NetworkTier _evaluateRawTier() {
    if (_consecutiveFailures >= 3) {
      return NetworkTier.l0Offline;
    }
    final failRate = _computeFailureRate();
    if (_ewmaRttMs > 1500.0 ||
        failRate > 0.20 ||
        _estimatedUplinkBps < 30 * 1024.0) {
      return NetworkTier.l1ExtremeWeak;
    }
    if (_ewmaRttMs > 400.0 || failRate > 0.05) {
      return NetworkTier.l2Weak;
    }
    return NetworkTier.l3Good;
  }

  void _applyWithHysteresis(NetworkTier rawTarget) {
    // 连续 3 次失败直接进 L0，不做拖延
    if (rawTarget == NetworkTier.l0Offline) {
      _currentTier = NetworkTier.l0Offline;
      _pendingCandidate = null;
      _candidateStreak = 0;
      _emit();
      return;
    }

    // 从 L0 恢复只要收到 1 次成功，立刻先恢复到目标级，避免恢复后死等
    if (_currentTier == NetworkTier.l0Offline && _consecutiveFailures == 0) {
      _currentTier = rawTarget;
      _pendingCandidate = null;
      _candidateStreak = 0;
      _emit();
      return;
    }

    if (rawTarget == _currentTier) {
      _pendingCandidate = null;
      _candidateStreak = 0;
      _emit();
      return;
    }

    final isDegrading = rawTarget.index < _currentTier.index;
    final requiredStreak = isDegrading ? 2 : 3;

    if (_pendingCandidate == rawTarget) {
      _candidateStreak++;
    } else {
      _pendingCandidate = rawTarget;
      _candidateStreak = 1;
    }

    if (_candidateStreak >= requiredStreak) {
      _currentTier = rawTarget;
      _pendingCandidate = null;
      _candidateStreak = 0;
    }
    _emit();
  }

  void _emit() {
    if (!_controller.isClosed) {
      _controller.add(current);
    }
  }

  void dispose() {
    _controller.close();
  }
}
