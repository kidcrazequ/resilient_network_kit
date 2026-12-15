import 'dart:async';
import 'dart:typed_data';
import 'package:dio/dio.dart';
import 'package:flutter_test/flutter_test.dart';
import 'package:resilient_network_kit/resilient_network_kit.dart';

class _ControlledWs implements MessageSocketTransport {
  final _bus = StreamController<Uint8List>.broadcast();
  final firstSend = Completer<SendMessageProto>();
  int sends = 0;

  @override
  Stream<Uint8List> get incomingFrames => _bus.stream;

  @override
  bool get isConnected => true;

  @override
  Future<void> connect() async {}

  @override
  Future<void> close() => _bus.close();

  @override
  Future<void> send(Uint8List frameBytes) async {
    final frame = BinaryFrame.decode(frameBytes);
    if (frame.type != FrameType.msgSend) return;
    sends++;
    final req = SendMessageProto.decode(frame.payload);
    if (!firstSend.isCompleted) firstSend.complete(req);
  }

  void pushAck(SendMessageAckProto ack) {
    _bus.add(BinaryFrame(
      type: FrameType.msgAck,
      flags: FrameFlags.protobuf,
      payload: ack.encode(),
    ).encode());
  }
}

void main() {
  group('代码审查 R02–R11 核心回归测试', () {
    test('R07：历史慢上传不会在恢复 60 次低延迟请求后永久锁死 L1 媒体通道', () {
      final quality = NetworkQualityEngine();
      final scheduler = NetworkQoSScheduler(quality);
      addTearDown(() {
        scheduler.dispose();
        quality.dispose();
      });

      for (var i = 0; i < 12; i++) {
        quality.recordSample(
          success: true,
          rttMs: 120,
          uploadedBytes: 4096,
          uploadDurationMs: 1000,
        );
      }
      expect(quality.current.tier, NetworkTier.l1ExtremeWeak);
      expect(
          scheduler.isAllowedInCurrentTier(RequestPriority.p2Media), isFalse);

      for (var i = 0; i < 60; i++) {
        quality.recordSample(success: true, rttMs: 15);
      }
      expect(scheduler.isAllowedInCurrentTier(RequestPriority.p2Media), isTrue);
    });

    test('R07：EdgeCloudRouter 健康探测成功后应上报质量引擎以退出 L0 离线态', () async {
      final quality = NetworkQualityEngine();
      quality.markOsOffline();
      expect(quality.current.tier, NetworkTier.l0Offline);

      final router = EdgeCloudRouter(
        cloudBaseUrl: 'https://cloud.test',
        qualityEngine: quality,
        prober: (url, _) async => (ok: true, stationId: null, rttMs: 25),
      );
      addTearDown(() {
        router.dispose();
        quality.dispose();
      });

      await router.probeAndSelect();
      expect(quality.current.tier, isNot(NetworkTier.l0Offline));
    });

    test('R08 & R10：L2 为 P0 预留槽位；去重超时不泄漏未捕获异常；同步抛错释放槽位', () async {
      final quality = NetworkQualityEngine();
      final scheduler = NetworkQoSScheduler(quality);
      addTearDown(() {
        scheduler.dispose();
        quality.dispose();
      });

      // R10 A01：已捕获的超时绝不向 Zone 泄漏第二份异常
      final uncaught = <Object>[];
      final done = Completer<void>();
      runZonedGuarded(() async {
        await expectLater(
          scheduler.enqueue<int>(
            priority: RequestPriority.p0Realtime,
            dedupKey: 'dedup:timeout',
            execute: () async => throw TimeoutException('boom'),
          ),
          throwsA(isA<TimeoutException>()),
        );
        await Future<void>.delayed(const Duration(milliseconds: 20));
        done.complete();
      }, (e, _) => uncaught.add(e));
      await done.future;
      expect(uncaught, isEmpty);

      // R10 A06：同步抛错必须释放并发槽位
      try {
        await scheduler.enqueue<int>(
          priority: RequestPriority.p1Foreground,
          execute: () => throw StateError('sync error'),
        );
      } on StateError catch (_) {}
      await Future<void>.delayed(Duration.zero);
      expect(scheduler.activeCount, 0);

      // R08 A04：L2 媒体占满配额时，P0 实时文字仍立即可发
      quality.setManualOverride(NetworkTier.l2Weak);
      final gate = Completer<void>();
      final mediaTasks = List.generate(
        3,
        (_) => scheduler.enqueue<void>(
          priority: RequestPriority.p2Media,
          execute: () => gate.future,
        ),
      );
      var p0Started = false;
      final p0 = scheduler.enqueue<void>(
        priority: RequestPriority.p0Realtime,
        execute: () async => p0Started = true,
      );
      await Future<void>.delayed(Duration.zero);
      expect(p0Started, isTrue);
      gate.complete();
      await Future.wait([...mediaTasks, p0]);
    });

    test('R10 & R02：即时发消息与 Outbox 轮询共享同一在途帧；边缘暂存标为 edgeBuffered 而非 sentAck',
        () async {
      final db = await FieldAppDatabase.openInMemory();
      final ws = _ControlledWs();
      final quality = NetworkQualityEngine();
      final scheduler = NetworkQoSScheduler(quality);
      final router = EdgeCloudRouter(cloudBaseUrl: 'http://127.0.0.1');
      var fallbacks = 0;

      final engine = ResilientMessageEngine(
        db: db,
        qualityEngine: quality,
        scheduler: scheduler,
        router: router,
        transport: ws,
        wsAckTimeout: const Duration(milliseconds: 300),
        httpFallbackSender: (m) async {
          fallbacks++;
          return SendMessageAckProto(
            clientMsgId: m.clientMsgId,
            serverMsgId: 'edge_123456',
            convId: m.convId,
            seq: 0,
            serverTimeMs: 10,
            deduplicated: false,
            edgeBuffered: true,
          );
        },
        seqSyncFetcher: (cid, from, lim) async =>
            (items: <MessageEntity>[], nextSeq: from, hasMore: false),
      );
      final dio = Dio();
      final worker = OutboxSyncWorker(
        db: db,
        qualityEngine: quality,
        scheduler: scheduler,
        router: router,
        dio: dio,
        messageEngine: engine,
      );
      addTearDown(() async {
        worker.stop();
        await engine.dispose();
        dio.close(force: true);
        scheduler.dispose();
        quality.dispose();
        router.dispose();
        await db.close();
      });

      await engine.sendMessage(
          convId: 'conv:s:ops', senderId: 'op', content: 'once');
      final first = await ws.firstSend.future;
      final poll = worker.drainOnce();
      await Future<void>.delayed(const Duration(milliseconds: 50));
      ws.pushAck(SendMessageAckProto(
        clientMsgId: first.clientMsgId,
        serverMsgId: 'srv-1',
        convId: first.convId,
        seq: 1,
        serverTimeMs: 10,
        deduplicated: false,
      ));
      await poll;
      await Future<void>.delayed(const Duration(milliseconds: 320));
      expect(ws.sends, 1);
      expect(fallbacks, 0);

      // 模拟边缘暂存回执：必须标为 edgeBuffered 且保留 Outbox 跟踪记录
      final edgeRouter = EdgeCloudRouter(
        cloudBaseUrl: 'http://127.0.0.1',
        edgeBaseUrl: 'http://127.0.0.1:8443',
        prober: (url, _) async => (ok: true, stationId: 's', rttMs: 5),
      );
      await edgeRouter.probeAndSelect();
      final edgeEngine = ResilientMessageEngine(
        db: db,
        qualityEngine: quality,
        scheduler: scheduler,
        router: edgeRouter,
        transport: ws,
        httpFallbackSender: (m) async => SendMessageAckProto(
          clientMsgId: m.clientMsgId,
          serverMsgId: 'edge_abcdef',
          convId: m.convId,
          seq: 0,
          serverTimeMs: 20,
          deduplicated: false,
          edgeBuffered: true,
        ),
        seqSyncFetcher: (cid, from, lim) async =>
            (items: <MessageEntity>[], nextSeq: from, hasMore: false),
      );
      addTearDown(() async {
        await edgeEngine.dispose();
        edgeRouter.dispose();
      });
      final sent = await edgeEngine.sendMessage(
        convId: 'conv:s:edge',
        senderId: 'op',
        content: 'edge only',
      );
      await Future<void>.delayed(const Duration(milliseconds: 40));
      final stored = (await db.getMessagesOnce('conv:s:edge')).single;
      expect(stored.clientMsgId, sent.clientMsgId);
      expect(stored.sendState, MessageSendState.edgeBuffered);
      expect(await db.watchPendingOutboxCount().first, greaterThan(0));
    });

    test('R11：晚到的 Token 刷新结果不得覆盖已执行的登出状态', () async {
      AuthSession buildUser(String id) => AuthSession(
            userId: id,
            displayName: id,
            allowedStationIds: const ['WF-GANSU-01'],
            accessToken: 'tok',
            refreshToken: 'ref',
            accessExpiresAtMs: DateTime.now().millisecondsSinceEpoch + 300000,
            offlineGraceUntilMs: DateTime.now().millisecondsSinceEpoch + 900000,
          );

      final started = Completer<void>();
      final pending = Completer<AuthSession>();
      final auth = AuthSessionManager(
        store: InMemorySecureStore(),
        tokenRefresher: (_) async {
          started.complete();
          return pending.future;
        },
      );
      addTearDown(auth.dispose);

      await auth.setSession(buildUser('op_gansu'));
      final refreshFuture = auth.refreshTokenSingleFlight();
      await started.future;
      await auth.logout();
      expect(auth.isAuthenticated, isFalse);

      pending.complete(buildUser('op_gansu'));
      await refreshFuture;
      expect(auth.isAuthenticated, isFalse);
      expect(auth.currentSession, isNull);
    });
  });
}
