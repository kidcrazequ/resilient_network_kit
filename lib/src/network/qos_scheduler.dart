import 'dart:async';
import 'dart:collection';
import 'package:dio/dio.dart';
import 'network_quality_engine.dart';

enum RequestPriority {
  p0Realtime(0), // 文字消息、紧急指令、心跳、Token 续期
  p1Foreground(1), // 当前可见页面首屏数据
  p2Media(2), // 图片/语音/视频分片上传下载
  p3Background(3); // 埋点、日志、离线包静默更新

  const RequestPriority(this.level);
  final int level;
}

class _ScheduledTask<T> {
  final RequestPriority priority;
  final String? dedupKey;
  final CancelToken? cancelToken;
  final Future<T> Function() execute;
  final Completer<T> completer = Completer<T>();

  _ScheduledTask({
    required this.priority,
    required this.execute,
    this.dedupKey,
    this.cancelToken,
  });

  bool get isCancelled => cancelToken?.isCancelled ?? false;
}

/// 智能 QoS 优先级调度器 + SingleFlight 请求去重 + 离页即取消
///
/// 核心保障：
/// - L0 离线：并发 0，拒绝无谓请求（由 Outbox 持久排队）；
/// - L1 极弱网：并发压至 2，物理熔断 P2 媒体与 P3 埋点，保住 P0 文字消息秒达；
/// - L2 一般弱网：并发 3，暂停 P3 后台埋点；
/// - L3 正常网络：并发 6，全量放行并冲刷积压队列。
class NetworkQoSScheduler {
  final NetworkQualityEngine _qualityEngine;
  StreamSubscription<NetworkQualitySnapshot>? _tierSub;

  NetworkTier _lastPumpedTier = NetworkTier.l3Good;
  int _activeCount = 0;
  int _activeMediaCount = 0;
  bool _disposed = false;

  final Map<RequestPriority, Queue<_ScheduledTask<dynamic>>> _queues = {
    for (final p in RequestPriority.values) p: Queue(),
  };

  // SingleFlight：相同 dedupKey 的并发在途请求复用同一条物理 Future
  final Map<String, Future<dynamic>> _inFlightByKey = {};

  NetworkQoSScheduler(this._qualityEngine) {
    _lastPumpedTier = _qualityEngine.current.tier;
    _tierSub = _qualityEngine.stream.listen((snap) {
      updateNetworkTier(snap.tier);
    });
  }

  /// 实时读取 QualityEngine 单一数据源，彻底消除 broadcast Stream 微任务竞态
  NetworkTier get currentTier => _qualityEngine.current.tier;
  int get activeCount => _activeCount;
  int get totalQueuedCount =>
      _queues.values.fold(0, (sum, q) => sum + q.length);

  int get maxConcurrency => switch (currentTier) {
        NetworkTier.l0Offline => 0,
        NetworkTier.l1ExtremeWeak => 2,
        NetworkTier.l2Weak => 3,
        NetworkTier.l3Good => 6,
      };

  /// 媒体/后台并发上限：在 L2/L3 下始终为 P0/P1 实时文字与首屏保留至少 1 个独立并发槽位
  int get maxMediaConcurrency => switch (currentTier) {
        NetworkTier.l0Offline => 0,
        NetworkTier.l1ExtremeWeak => 0,
        NetworkTier.l2Weak => 2,
        NetworkTier.l3Good => 4,
      };

  bool isAllowedInCurrentTier(RequestPriority priority) {
    return switch (currentTier) {
      NetworkTier.l0Offline => false,
      NetworkTier.l1ExtremeWeak => priority == RequestPriority.p0Realtime ||
          priority == RequestPriority.p1Foreground,
      NetworkTier.l2Weak => priority != RequestPriority.p3Background,
      NetworkTier.l3Good => true,
    };
  }

  void updateNetworkTier(NetworkTier newTier) {
    if (_lastPumpedTier == newTier) return;
    _lastPumpedTier = newTier;
    _pump();
  }

  /// 将请求提交到优先级调度器
  /// 若配置 failFastWhenBlocked=true，在 L0/熔断状态下立刻抛出 StateError 而不挂起等待。
  Future<T> enqueue<T>({
    required RequestPriority priority,
    required Future<T> Function() execute,
    String? dedupKey,
    CancelToken? cancelToken,
    bool failFastWhenBlocked = false,
  }) {
    if (cancelToken?.isCancelled ?? false) {
      return Future<T>.error(
        DioException.requestCancelled(
          requestOptions: RequestOptions(path: dedupKey ?? ''),
          reason: 'Cancelled before enqueue',
        ),
      );
    }

    if (dedupKey != null && _inFlightByKey.containsKey(dedupKey)) {
      return _inFlightByKey[dedupKey]! as Future<T>;
    }

    if (failFastWhenBlocked && !isAllowedInCurrentTier(priority)) {
      return Future<T>.error(
        StateError(
            'Blocked by QoS tier ${currentTier.code} for priority ${priority.name}'),
      );
    }

    final task = _ScheduledTask<T>(
      priority: priority,
      execute: execute,
      dedupKey: dedupKey,
      cancelToken: cancelToken,
    );

    if (cancelToken != null) {
      cancelToken.whenCancel.then((err) {
        if (dedupKey != null &&
            identical(_inFlightByKey[dedupKey], task.completer.future)) {
          _inFlightByKey.remove(dedupKey);
        }
        if (!task.completer.isCompleted) {
          task.completer.completeError(err);
        }
      });
    }

    if (dedupKey != null) {
      _inFlightByKey[dedupKey] = task.completer.future;
    }

    _queues[priority]!.addLast(task);
    _pump();
    return task.completer.future;
  }

  void _releaseDedupKey(_ScheduledTask<dynamic> task) {
    final key = task.dedupKey;
    if (key != null && identical(_inFlightByKey[key], task.completer.future)) {
      _inFlightByKey.remove(key);
    }
  }

  void _pump() {
    if (_disposed) return;
    while (_activeCount < maxConcurrency) {
      final next = _popHighestAllowedTask();
      if (next == null) break;
      if (next.isCancelled) {
        _releaseDedupKey(next);
        continue;
      }

      final isMediaSlot = next.priority == RequestPriority.p2Media ||
          next.priority == RequestPriority.p3Background;
      _activeCount++;
      if (isMediaSlot) _activeMediaCount++;

      // 使用 Future.sync 包裹，确保同步抛错也能经唯一 Future 链释放并发槽位并清理去重表，不泄漏未捕获异常
      Future<dynamic>.sync(next.execute).then(
        (res) {
          _releaseDedupKey(next);
          if (!next.completer.isCompleted) {
            next.completer.complete(res);
          }
        },
        onError: (Object err, StackTrace st) {
          _releaseDedupKey(next);
          if (!next.completer.isCompleted) {
            next.completer.completeError(err, st);
          }
        },
      ).whenComplete(() {
        _activeCount--;
        if (isMediaSlot) _activeMediaCount--;
        _pump();
      });
    }
  }

  _ScheduledTask<dynamic>? _popHighestAllowedTask() {
    for (final p in RequestPriority.values) {
      if (!isAllowedInCurrentTier(p)) continue;
      final isMediaSlot =
          p == RequestPriority.p2Media || p == RequestPriority.p3Background;
      if (isMediaSlot && _activeMediaCount >= maxMediaConcurrency) {
        continue;
      }
      final q = _queues[p]!;
      while (q.isNotEmpty) {
        final t = q.removeFirst();
        if (!t.isCancelled) return t;
        _releaseDedupKey(t);
      }
    }
    return null;
  }

  void dispose() {
    _disposed = true;
    _tierSub?.cancel();
    _inFlightByKey.clear();
    for (final q in _queues.values) {
      while (q.isNotEmpty) {
        final t = q.removeFirst();
        if (!t.completer.isCompleted) {
          t.completer.completeError(
            DioException.requestCancelled(
              requestOptions: RequestOptions(path: t.dedupKey ?? ''),
              reason: 'NetworkQoSScheduler disposed',
            ),
          );
        }
      }
    }
  }
}

/// 请求批合并器（BatchCoalescer）
/// 将短时间窗口内产生的多个零散小上报（如已读回执、传感器小点位、埋点）合并为一次 Batch 请求，
/// 大幅削减弱网下 RTT 与协议头开销。
class BatchCoalescer<T> {
  final Duration window;
  final int maxBatchSize;
  final Future<void> Function(List<T> batch) onFlush;

  final List<T> _buffer = [];
  Timer? _timer;

  BatchCoalescer({
    required this.onFlush,
    this.window = const Duration(milliseconds: 500),
    this.maxBatchSize = 20,
  });

  void add(T item) {
    _buffer.add(item);
    if (_buffer.length >= maxBatchSize) {
      unawaited(flushNow());
      return;
    }
    _timer ??= Timer(window, () => unawaited(flushNow()));
  }

  Future<void> flushNow() async {
    _timer?.cancel();
    _timer = null;
    if (_buffer.isEmpty) return;
    final batch = List<T>.from(_buffer);
    _buffer.clear();
    await onFlush(batch);
  }

  void dispose() {
    _timer?.cancel();
    _buffer.clear();
  }
}
