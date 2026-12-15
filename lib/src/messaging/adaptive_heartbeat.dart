import 'dart:async';

/// 自适应心跳与快超时假死熔断控制器（借鉴微信 Mars Smart Heartbeat）
///
/// 核心能力：
/// 1. 业务流量顺风车（Piggyback）：任意上下行业务数据包收发均重置心跳定时器，省流省电；
/// 2. NAT 老化步长探测：45s -> 90s -> 150s -> 240s 阶梯探测，掉线自动回退上一安全步长并按网络特征记忆；
/// 3. 快超时假死判定：发出极简 16B PING 后若 4s 无 PONG，立刻补发二次探活；连续 2 次无回应
///    直接触发 onZombieDetected() 强制掐断重建，不等系统 60s~15min TCP 超时！
class AdaptiveHeartbeatController {
  final List<Duration> intervalLadder;
  final Duration fastProbeTimeout;
  final int maxMissedProbes;
  final Future<void> Function(int pingSeq) onSendPing;
  final Future<void> Function(String reason) onZombieDetected;
  final void Function(int rttMs)? onPongRtt;

  final Map<String, int> _cachedLadderIndexByNetKey = {};

  int _ladderIndex = 0;
  int _consecutiveSuccessAtCurrentStep = 0;
  int _missedProbes = 0;
  int _pingSeq = 0;
  int? _lastPingSentAtMs;
  String _networkKey = 'default';
  bool _running = false;

  Timer? _idleTimer;
  Timer? _pongTimeoutTimer;

  AdaptiveHeartbeatController({
    required this.onSendPing,
    required this.onZombieDetected,
    this.onPongRtt,
    this.intervalLadder = const [
      Duration(seconds: 45),
      Duration(seconds: 90),
      Duration(seconds: 150),
      Duration(seconds: 240),
    ],
    this.fastProbeTimeout = const Duration(seconds: 4),
    this.maxMissedProbes = 2,
  });

  Duration get currentInterval => intervalLadder[_ladderIndex];
  int get currentLadderIndex => _ladderIndex;

  void start({String networkKey = 'default'}) {
    _networkKey = networkKey;
    _ladderIndex = _cachedLadderIndexByNetKey[networkKey] ?? 0;
    _consecutiveSuccessAtCurrentStep = 0;
    _missedProbes = 0;
    _running = true;
    _scheduleNextIdlePing();
  }

  void stop() {
    _running = false;
    _idleTimer?.cancel();
    _pongTimeoutTimer?.cancel();
    _idleTimer = null;
    _pongTimeoutTimer = null;
  }

  /// 任意业务数据包发出或收到时调用：Piggyback 重置心跳计时，并清除假死计数
  void onBusinessTrafficActivity() {
    if (!_running) return;
    _missedProbes = 0;
    _pongTimeoutTimer?.cancel();
    _pongTimeoutTimer = null;
    _scheduleNextIdlePing();
  }

  /// 收到服务端 PONG 时调用
  void onPongReceived() {
    if (!_running) return;
    _pongTimeoutTimer?.cancel();
    _pongTimeoutTimer = null;
    _missedProbes = 0;

    if (_lastPingSentAtMs != null) {
      final rtt = DateTime.now().millisecondsSinceEpoch - _lastPingSentAtMs!;
      onPongRtt?.call(rtt < 0 ? 0 : rtt);
      _lastPingSentAtMs = null;
    }

    // 连续 3 次在当前步长稳定保活，则尝试向下一更省电步长迈进
    _consecutiveSuccessAtCurrentStep++;
    if (_consecutiveSuccessAtCurrentStep >= 3 &&
        _ladderIndex < intervalLadder.length - 1) {
      _ladderIndex++;
      _consecutiveSuccessAtCurrentStep = 0;
      _cachedLadderIndexByNetKey[_networkKey] = _ladderIndex;
    }
    _scheduleNextIdlePing();
  }

  /// 若外部感知当前步长发生静默断连，回退到上一稳定步长
  void onSilentDisconnectObserved() {
    if (_ladderIndex > 0) {
      _ladderIndex--;
      _cachedLadderIndexByNetKey[_networkKey] = _ladderIndex;
    }
    _consecutiveSuccessAtCurrentStep = 0;
  }

  /// 立刻发起一次快探活（例如 App 切回前台或发消息超时时）
  Future<void> triggerImmediateProbe() async {
    if (!_running) return;
    _idleTimer?.cancel();
    await _sendProbe();
  }

  void _scheduleNextIdlePing() {
    _idleTimer?.cancel();
    if (!_running) return;
    _idleTimer = Timer(currentInterval, () {
      unawaited(_sendProbe());
    });
  }

  Future<void> _sendProbe() async {
    if (!_running) return;
    _pingSeq++;
    _lastPingSentAtMs = DateTime.now().millisecondsSinceEpoch;
    try {
      await onSendPing(_pingSeq);
    } catch (_) {
      await _handleProbeTimeout();
      return;
    }

    _pongTimeoutTimer?.cancel();
    _pongTimeoutTimer = Timer(fastProbeTimeout, () {
      unawaited(_handleProbeTimeout());
    });
  }

  Future<void> _handleProbeTimeout() async {
    if (!_running) return;
    _missedProbes++;
    if (_missedProbes >= maxMissedProbes) {
      onSilentDisconnectObserved();
      stop();
      await onZombieDetected(
        'Zombie socket: $maxMissedProbes consecutive PING probes timed out (${fastProbeTimeout.inMilliseconds}ms each)',
      );
      return;
    }
    // 第一次无回应立刻补发第二次探测包，绝不等待整轮心跳间隔
    await _sendProbe();
  }
}
