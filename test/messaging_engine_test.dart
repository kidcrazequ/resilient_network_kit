import 'dart:async';
import 'dart:convert';
import 'dart:typed_data';
import 'package:flutter_test/flutter_test.dart';

import 'package:resilient_network_kit/resilient_network_kit.dart';

class _FakeSocketTransport implements MessageSocketTransport {
  final StreamController<Uint8List> controller =
      StreamController<Uint8List>.broadcast();
  bool connected = true;
  bool blackhole = false;
  final List<BinaryFrame> sentFrames = [];

  @override
  Stream<Uint8List> get incomingFrames => controller.stream;

  @override
  bool get isConnected => connected;

  @override
  Future<void> connect() async {
    connected = true;
  }

  @override
  Future<void> send(Uint8List frameBytes) async {
    if (!connected) throw StateError('disconnected');
    sentFrames.add(BinaryFrame.decode(frameBytes));
    // blackhole=true 时吞掉数据包不给任何回应
  }

  @override
  Future<void> close() async {
    connected = false;
  }
}

void main() {
  group('高可靠弱网消息引擎单元测试', () {
    test('自适应心跳：4s 快超时连续 2 次无 PONG 自动判定假死熔断', () async {
      var pings = 0;
      String? zombieReason;

      final hb = AdaptiveHeartbeatController(
        intervalLadder: const [
          Duration(milliseconds: 50),
          Duration(milliseconds: 100)
        ],
        fastProbeTimeout: const Duration(milliseconds: 40),
        maxMissedProbes: 2,
        onSendPing: (_) async => pings++,
        onZombieDetected: (reason) async => zombieReason = reason,
      );

      hb.start();
      await Future<void>.delayed(const Duration(milliseconds: 220));
      expect(pings, 2);
      expect(zombieReason, isNotNull);
      hb.stop();
    });

    test('双通道应急降级：长连遭遇黑洞 2.5s 无 ACK 时自动无缝切 HTTP/3 短连必达，且同一 client_msg_id 幂等',
        () async {
      final db = await FieldAppDatabase.openInMemory();
      final quality = NetworkQualityEngine();
      final scheduler = NetworkQoSScheduler(quality);
      final router = EdgeCloudRouter(cloudBaseUrl: 'http://127.0.0.1:8080');
      final transport = _FakeSocketTransport()..blackhole = true;

      final receivedHttpIds = <String>[];
      final engine = ResilientMessageEngine(
        db: db,
        qualityEngine: quality,
        scheduler: scheduler,
        router: router,
        transport: transport,
        wsAckTimeout: const Duration(milliseconds: 80),
        fastProbeTimeout: const Duration(milliseconds: 60),
        httpFallbackSender: (req) async {
          receivedHttpIds.add(req.clientMsgId);
          return SendMessageAckProto(
            clientMsgId: req.clientMsgId,
            serverMsgId: 'srv_http_1',
            convId: req.convId,
            seq: 1,
            serverTimeMs: DateTime.now().millisecondsSinceEpoch,
            deduplicated: false,
          );
        },
        seqSyncFetcher: (_, fromSeq, __) async =>
            (items: const <MessageEntity>[], nextSeq: fromSeq, hasMore: false),
      );

      final localMsg = await engine.sendMessage(
        convId: 'conv:WF-GANSU-01:ops_group',
        senderId: 'op_zhangwei',
        content: '3号塔筒紧急停机汇报',
      );
      await Future<void>.delayed(const Duration(milliseconds: 200));

      expect(engine.httpFallbackCount, 1);
      expect(receivedHttpIds, [localMsg.clientMsgId]);

      final stored = await db.getMessagesOnce('conv:WF-GANSU-01:ops_group');
      expect(stored.length, 1);
      expect(stored.first.sendState, MessageSendState.sentAck);
      expect(stored.first.seq, 1);

      await engine.dispose();
      scheduler.dispose();
      router.dispose();
      quality.dispose();
      await db.close();
    });

    test('Seq 空洞检测与增量补拉：本地水位 102 收到推送 105，自动补齐 103 与 104', () async {
      final db = await FieldAppDatabase.openInMemory();
      final quality = NetworkQualityEngine();
      final scheduler = NetworkQoSScheduler(quality);
      final router = EdgeCloudRouter(cloudBaseUrl: 'http://127.0.0.1:8080');
      final transport = _FakeSocketTransport();
      const convId = 'conv:WF-GANSU-01:ops_group';

      await db.upsertCursor(scopeKey: 'conv:$convId', lastSeq: 102);

      var syncCalls = 0;
      final engine = ResilientMessageEngine(
        db: db,
        qualityEngine: quality,
        scheduler: scheduler,
        router: router,
        transport: transport,
        httpFallbackSender: (_) => throw UnimplementedError(),
        seqSyncFetcher: (cid, fromSeq, limit) async {
          syncCalls++;
          expect(fromSeq, 102);
          return (
            items: [
              MessageEntity(
                clientMsgId: 'c103',
                serverMsgId: 's103',
                convId: cid,
                seq: 103,
                senderId: 'dispatch',
                msgType: 1,
                content: 'gap 103',
                sendState: MessageSendState.sentAck,
                createdAt: 103,
              ),
              MessageEntity(
                clientMsgId: 'c104',
                serverMsgId: 's104',
                convId: cid,
                seq: 104,
                senderId: 'dispatch',
                msgType: 1,
                content: 'gap 104',
                sendState: MessageSendState.sentAck,
                createdAt: 104,
              ),
              MessageEntity(
                clientMsgId: 'c105',
                serverMsgId: 's105',
                convId: cid,
                seq: 105,
                senderId: 'dispatch',
                msgType: 1,
                content: 'push 105',
                sendState: MessageSendState.sentAck,
                createdAt: 105,
              ),
            ],
            nextSeq: 105,
            hasMore: false,
          );
        },
      );

      // 注入 seq=105 的跳跃推送帧
      final push = BinaryFrame(
        type: FrameType.msgPush,
        payload: Uint8List.fromList(utf8.encode(jsonEncode({
          'client_msg_id': 'c105',
          'server_msg_id': 's105',
          'conv_id': convId,
          'seq': 105,
          'sender_id': 'dispatch',
          'msg_type': 1,
          'content': 'push 105',
          'created_at': 105,
        }))),
      );
      transport.controller.add(push.encode());
      await Future<void>.delayed(const Duration(milliseconds: 120));

      expect(syncCalls, 1);
      final msgs = await db.getMessagesOnce(convId);
      expect(msgs.map((e) => e.seq).toList(), [103, 104, 105]);
      expect((await db.getCursor('conv:$convId'))?.lastSeq, 105);

      await engine.dispose();
      scheduler.dispose();
      router.dispose();
      quality.dispose();
      await db.close();
    });

    test('ReconnectPolicy Full Jitter 退避受限于 maxDelay 且 reset 立刻清零', () {
      final policy = ReconnectPolicy(
        baseDelay: const Duration(seconds: 1),
        maxDelay: const Duration(seconds: 16),
      );
      for (var i = 0; i < 8; i++) {
        final d = policy.nextDelay();
        expect(d.inMilliseconds, greaterThanOrEqualTo(150));
        expect(d.inSeconds, lessThanOrEqualTo(16));
      }
      policy.reset();
      expect(policy.attempt, 0);
    });
  });
}
