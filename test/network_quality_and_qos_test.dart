import 'package:dio/dio.dart';
import 'package:flutter_test/flutter_test.dart';

import 'package:resilient_network_kit/resilient_network_kit.dart';

void main() {
  group('NetworkQualityEngine & QoS 调度器单元测试', () {
    test('高延迟触发滞回防抖降级至 L1，连续 3 次失败直接进 L0 黑洞', () {
      final engine = NetworkQualityEngine();
      expect(engine.current.tier, NetworkTier.l3Good);

      // 连续高 RTT 样本：单次偶发抖动不立刻跳变，连续 2 次高延迟才降级
      engine.recordSample(success: true, rttMs: 2500);
      engine.recordSample(success: true, rttMs: 2500);
      engine.recordSample(success: true, rttMs: 2500);
      engine.recordSample(success: true, rttMs: 2500);
      engine.recordSample(success: true, rttMs: 2500);
      expect(engine.current.tier, NetworkTier.l1ExtremeWeak);

      // 连续 3 次请求失败直接判定 L0 离线/黑洞
      engine.recordSample(success: false);
      engine.recordSample(success: false);
      engine.recordSample(success: false);
      expect(engine.current.tier, NetworkTier.l0Offline);
      engine.dispose();
    });

    test('L1 极弱网物理熔断 P2 媒体与 P3 埋点，保底 P0 文字优先执行，升回 L3 后自动放行', () async {
      final engine = NetworkQualityEngine();
      final scheduler = NetworkQoSScheduler(engine);
      engine.setManualOverride(NetworkTier.l1ExtremeWeak);
      expect(scheduler.maxConcurrency, 2);

      var mediaExecuted = false;
      var telemetryExecuted = false;
      var p0Executed = false;

      final mediaFuture = scheduler.enqueue<String>(
        priority: RequestPriority.p2Media,
        execute: () async {
          mediaExecuted = true;
          return 'media_ok';
        },
      );
      final telemetryFuture = scheduler.enqueue<String>(
        priority: RequestPriority.p3Background,
        execute: () async {
          telemetryExecuted = true;
          return 'tel_ok';
        },
      );
      final p0Result = await scheduler.enqueue<String>(
        priority: RequestPriority.p0Realtime,
        execute: () async {
          p0Executed = true;
          return 'msg_ok';
        },
      );

      expect(p0Executed, isTrue);
      expect(p0Result, 'msg_ok');
      expect(mediaExecuted, isFalse);
      expect(telemetryExecuted, isFalse);

      // 信号恢复至 L3 后，积压的 P2 和 P3 自动唤醒执行
      engine.setManualOverride(NetworkTier.l3Good);
      expect(await mediaFuture, 'media_ok');
      expect(await telemetryFuture, 'tel_ok');

      scheduler.dispose();
      engine.dispose();
    });

    test('SingleFlight 去重与离页 CancelToken 取消生效', () async {
      final engine = NetworkQualityEngine();
      final scheduler = NetworkQoSScheduler(engine);
      var callCount = 0;

      final f1 = scheduler.enqueue<int>(
        priority: RequestPriority.p1Foreground,
        dedupKey: 'turbine:001',
        execute: () async {
          callCount++;
          await Future<void>.delayed(const Duration(milliseconds: 30));
          return 42;
        },
      );
      final f2 = scheduler.enqueue<int>(
        priority: RequestPriority.p1Foreground,
        dedupKey: 'turbine:001',
        execute: () async {
          callCount++;
          return 99;
        },
      );

      expect(await Future.wait([f1, f2]), [42, 42]);
      expect(callCount, 1);

      // 测试离页 CancelToken 提前取消
      final cancelToken = CancelToken()..cancel('left page');
      await expectLater(
        scheduler.enqueue<int>(
          priority: RequestPriority.p1Foreground,
          cancelToken: cancelToken,
          execute: () async => 1,
        ),
        throwsA(isA<DioException>()),
      );

      scheduler.dispose();
      engine.dispose();
    });

    test('BatchCoalescer 自动将多条零散事件合并为单次批次上报', () async {
      final batches = <List<int>>[];
      final coalescer = BatchCoalescer<int>(
        window: const Duration(milliseconds: 40),
        maxBatchSize: 5,
        onFlush: (batch) async => batches.add(batch),
      );

      for (var i = 0; i < 5; i++) {
        coalescer.add(i);
      }
      await Future<void>.delayed(const Duration(milliseconds: 20));
      expect(batches.length, 1);
      expect(batches.first, [0, 1, 2, 3, 4]);
      coalescer.dispose();
    });
  });
}
