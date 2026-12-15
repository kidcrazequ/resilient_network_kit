import 'dart:math';

/// 指数退避 + 全抖动重连策略（Exponential Backoff + Full Jitter）
///
/// 防护目的：当整班运维人员同时走出风机塔筒/隧道恢复 4G 信号时，
/// 避免所有人同时以固定 1s/2s 齐射后端引发“惊群效应（Thundering Herd）”。
class ReconnectPolicy {
  final Duration baseDelay;
  final Duration maxDelay;
  final Random _rng;
  int _attempt = 0;

  ReconnectPolicy({
    this.baseDelay = const Duration(seconds: 1),
    this.maxDelay = const Duration(seconds: 30),
    Random? random,
  }) : _rng = random ?? Random();

  int get attempt => _attempt;

  /// 计算下一次重连延迟：random(0, min(maxDelay, baseDelay * 2^attempt))
  Duration nextDelay() {
    final expFactor = 1 << (_attempt.clamp(0, 10));
    final capMs =
        min(maxDelay.inMilliseconds, baseDelay.inMilliseconds * expFactor);
    _attempt++;
    // 保留最低 150ms 抖动底线，避免 0ms 紧循环打满 CPU
    final jitterMs = capMs <= 150 ? capMs : 150 + _rng.nextInt(capMs - 150);
    return Duration(milliseconds: jitterMs);
  }

  /// 网络切换、App 切回前台、或建连成功时立即清零退避计数
  void reset() {
    _attempt = 0;
  }
}
