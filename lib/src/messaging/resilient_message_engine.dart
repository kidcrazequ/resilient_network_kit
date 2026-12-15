import 'dart:async';
import 'dart:convert';
import 'dart:io';
import 'dart:typed_data';
import 'package:dio/dio.dart';
import 'package:web_socket_channel/io.dart';
import 'package:web_socket_channel/web_socket_channel.dart';

import '../network/edge_cloud_router.dart';
import '../network/happy_eyeballs_connector.dart';
import '../network/network_quality_engine.dart';
import '../network/qos_scheduler.dart';
import '../protocol/binary_frame.dart';
import '../protocol/field_proto_codec.dart';
import '../storage/app_database.dart';
import '../utils/ulid.dart';
import 'adaptive_heartbeat.dart';
import 'reconnect_policy.dart';

typedef AccessTokenProvider = Future<String?> Function();

/// 可插拔长连接传输接口（方便生产使用 WebSocketChannel，单测注入故障/黑洞连接）
abstract class MessageSocketTransport {
  Stream<Uint8List> get incomingFrames;
  bool get isConnected;
  Future<void> connect();
  Future<void> send(Uint8List frameBytes);
  Future<void> close();
}

/// 生产级二进制 WebSocket 传输实现：
/// 1. 接入 HappyEyeballsConnector + HttpDnsResolver 250ms 双栈竞速（彻底规避假 IPv6 黑洞与 DNS 丢包）；
/// 2. wss:// 强制 SecureSocket.secure(socket, host: uri.host) 严格保持 TLS SNI 与域名证书校验；
/// 3. 握手头自动注入 Bearer JWT 认证凭据。
class WebSocketBinaryTransport implements MessageSocketTransport {
  final Uri uri;
  final HappyEyeballsConnector? happyEyeballs;
  final AccessTokenProvider? tokenProvider;

  WebSocketChannel? _channel;
  final StreamController<Uint8List> _controller =
      StreamController<Uint8List>.broadcast();
  StreamSubscription<dynamic>? _sub;
  bool _connected = false;

  WebSocketBinaryTransport(
    this.uri, {
    this.happyEyeballs,
    this.tokenProvider,
  });

  @override
  Stream<Uint8List> get incomingFrames => _controller.stream;

  @override
  bool get isConnected => _connected;

  @override
  Future<void> connect() async {
    await close();
    final token = tokenProvider != null ? await tokenProvider!() : null;
    final headers = <String, dynamic>{
      if (token != null && token.isNotEmpty) 'Authorization': 'Bearer $token',
    };

    if (happyEyeballs != null) {
      final ws = await _connectWithHappyEyeballs(headers);
      _channel = IOWebSocketChannel(ws);
    } else {
      final ws = await WebSocket.connect(uri.toString(), headers: headers);
      _channel = IOWebSocketChannel(ws);
    }

    _connected = true;
    _sub = _channel!.stream.listen(
      (event) {
        if (event is Uint8List) {
          _controller.add(event);
        } else if (event is List<int>) {
          _controller.add(Uint8List.fromList(event));
        }
      },
      onDone: () {
        _connected = false;
      },
      onError: (_) {
        _connected = false;
      },
    );
  }

  /// 使用 HttpDNS + HappyEyeballs v2 作为自定义 connectionFactory，交由 dart:io WebSocket 完成标准 RFC 6455 握手
  Future<WebSocket> _connectWithHappyEyeballs(
      Map<String, dynamic> extraHeaders) async {
    final customClient = HttpClient()
      ..connectionTimeout = const Duration(seconds: 8);
    customClient.connectionFactory =
        (Uri targetUri, String? proxyHost, int? proxyPort) async {
      final isTls = targetUri.scheme == 'https' || targetUri.scheme == 'wss';
      final port = targetUri.hasPort ? targetUri.port : (isTls ? 443 : 80);
      var cancelled = false;
      Socket? openedSocket;
      final socketFuture = () async {
        final raw = await happyEyeballs!.connect(targetUri.host, port);
        if (cancelled) {
          raw.destroy();
          throw const SocketException('WebSocket connection cancelled');
        }
        openedSocket = raw;
        if (isTls) {
          // 即使底层通过 HttpDNS IP 直连，依然严格以原始域名校验 TLS SNI 与证书！
          final secure = await SecureSocket.secure(raw, host: targetUri.host);
          if (cancelled) {
            secure.destroy();
            throw const SocketException('WebSocket TLS handshake cancelled');
          }
          openedSocket = secure;
          return secure;
        }
        return raw;
      }();
      return ConnectionTask.fromSocket(socketFuture, () {
        cancelled = true;
        openedSocket?.destroy();
      });
    };
    return WebSocket.connect(
      uri.toString(),
      headers: extraHeaders,
      customClient: customClient,
    );
  }

  @override
  Future<void> send(Uint8List frameBytes) async {
    if (!_connected || _channel == null) {
      throw StateError('WebSocket transport not connected');
    }
    _channel!.sink.add(frameBytes);
  }

  @override
  Future<void> close() async {
    _connected = false;
    await _sub?.cancel();
    _sub = null;
    await _channel?.sink.close();
    _channel = null;
  }
}

typedef HttpFallbackSender = Future<SendMessageAckProto> Function(
    SendMessageProto req);
typedef SeqSyncFetcher
    = Future<({List<MessageEntity> items, int nextSeq, bool hasMore})> Function(
        String convId, int fromSeq, int limit);

/// 高可靠弱网双通道消息引擎
///
/// 核心机制：
/// 1. 乐观上屏 + 原子 Outbox 落盘：零阻塞体验，崩溃不丢消息；
/// 2. 长连接优先 + 2.5s 无 ACK 自动降级 HTTP/3 短连接（携带同一个 client_msg_id，服务端严格幂等）；
/// 3. Seq 连续性检测与空洞补拉（Gap Filling）：收到 seq > last + 1 立刻批量拉齐缺口；
/// 4. 自适应心跳 + 4s 假死熔断 + Full Jitter 退避重连 + 前台/切网瞬时唤醒。
class ResilientMessageEngine {
  final FieldAppDatabase _db;
  final NetworkQualityEngine _qualityEngine;
  final NetworkQoSScheduler _scheduler;
  final EdgeCloudRouter _router;
  final MessageSocketTransport _transport;
  final HttpFallbackSender _httpFallbackSender;
  final SeqSyncFetcher _seqSyncFetcher;
  final AccessTokenProvider? _tokenProvider;
  final Duration wsAckTimeout;

  late final AdaptiveHeartbeatController heartbeat;
  final ReconnectPolicy reconnectPolicy;

  final Map<String, Completer<SendMessageAckProto>> _pendingWsAcks = {};
  final Map<String, Future<SendMessageAckProto>> _inFlightDeliveries = {};
  final Set<String> _syncingConvs = {};
  final Set<String> _watchedConvs = {};

  Set<String> get watchedConversations => Set.unmodifiable(_watchedConvs);
  bool isDeliveryInFlight(String clientMsgId) =>
      _inFlightDeliveries.containsKey(clientMsgId);

  StreamSubscription<Uint8List>? _frameSub;
  Timer? _reconnectTimer;
  bool _disposed = false;
  int _httpFallbackCount = 0;
  int _gapFillCount = 0;
  int _zombieResetCount = 0;

  int get httpFallbackCount => _httpFallbackCount;
  int get gapFillCount => _gapFillCount;
  int get zombieResetCount => _zombieResetCount;

  ResilientMessageEngine({
    required FieldAppDatabase db,
    required NetworkQualityEngine qualityEngine,
    required NetworkQoSScheduler scheduler,
    required EdgeCloudRouter router,
    required MessageSocketTransport transport,
    required HttpFallbackSender httpFallbackSender,
    required SeqSyncFetcher seqSyncFetcher,
    AccessTokenProvider? tokenProvider,
    this.wsAckTimeout = const Duration(milliseconds: 2500),
    Duration fastProbeTimeout = const Duration(seconds: 4),
    ReconnectPolicy? reconnectPolicy,
  })  : _db = db,
        _qualityEngine = qualityEngine,
        _scheduler = scheduler,
        _router = router,
        _transport = transport,
        _httpFallbackSender = httpFallbackSender,
        _seqSyncFetcher = seqSyncFetcher,
        _tokenProvider = tokenProvider,
        reconnectPolicy = reconnectPolicy ?? ReconnectPolicy() {
    heartbeat = AdaptiveHeartbeatController(
      fastProbeTimeout: fastProbeTimeout,
      onSendPing: (seq) async {
        final ts = DateTime.now().millisecondsSinceEpoch;
        final payload = ByteData(12)
          ..setUint32(0, seq, Endian.big)
          ..setInt64(4, ts, Endian.big);
        final frame = BinaryFrame(
          type: FrameType.ping,
          payload: payload.buffer.asUint8List(),
        );
        await _transport.send(frame.encode());
      },
      onPongRtt: (rttMs) {
        _qualityEngine.recordSample(success: true, rttMs: rttMs.toDouble());
      },
      onZombieDetected: (reason) async {
        _zombieResetCount++;
        _qualityEngine.recordSample(success: false);
        await _transport.close();
        _scheduleReconnect(immediate: true);
      },
    );

    _frameSub = _transport.incomingFrames.listen(_onIncomingBinaryFrame);
  }

  /// 基于 Dio 构建默认 HTTP/3 应急通道与 Seq 同步拉取器
  static ({HttpFallbackSender fallbackSender, SeqSyncFetcher syncFetcher})
      buildDioAdapters(
    Dio dio,
    EdgeCloudRouter router,
  ) {
    Future<SendMessageAckProto> sendViaHttp(SendMessageProto req) async {
      final targetBase = router.current.activeBaseUrl;
      final isEdge = router.current.mode == RouteMode.edgeLan;
      final resp = await dio.post<dynamic>(
        '$targetBase/v1/msg/send',
        data: isEdge
            ? {
                'client_msg_id': req.clientMsgId,
                'conv_id': req.convId,
                'sender_id': req.senderId,
                'msg_type': req.msgType,
                'content': req.content,
                'client_created_at': req.clientCreatedAt,
              }
            : req.encode(),
        options: Options(
          headers: {
            'Idempotency-Key': req.clientMsgId,
            if (!isEdge) 'Content-Type': 'application/x-protobuf',
            if (!isEdge) 'Accept': 'application/x-protobuf',
          },
          extra: {'channel': isEdge ? 'edge_lan' : 'http_fallback'},
        ),
      );

      if (resp.data is Uint8List) {
        return SendMessageAckProto.decode(resp.data as Uint8List);
      }
      final m = resp.data as Map<String, dynamic>;
      return SendMessageAckProto(
        clientMsgId: m['client_msg_id'] as String,
        serverMsgId: m['server_msg_id'] as String,
        convId: m['conv_id'] as String,
        seq: (m['seq'] as num?)?.toInt() ?? 0,
        serverTimeMs: (m['server_time_ms'] as num?)?.toInt() ?? 0,
        deduplicated: (m['deduplicated'] as bool?) ?? false,
        edgeBuffered: (m['edge_buffered'] as bool?) ?? false,
      );
    }

    Future<({List<MessageEntity> items, int nextSeq, bool hasMore})> syncSeq(
      String convId,
      int fromSeq,
      int limit,
    ) async {
      final resp = await dio.post<dynamic>(
        '${router.cloudBaseUrl}/v1/sync',
        data: {'conv_id': convId, 'from_seq': fromSeq, 'limit': limit},
        options: Options(extra: {'channel': 'cloud'}),
      );
      final data = resp.data as Map<String, dynamic>;
      final rawItems = (data['items'] as List<dynamic>? ?? const []);
      final items = rawItems.map((e) {
        final m = e as Map<String, dynamic>;
        return MessageEntity(
          clientMsgId: m['client_msg_id'] as String,
          serverMsgId: m['server_msg_id'] as String?,
          convId: m['conv_id'] as String,
          seq: (m['seq'] as num?)?.toInt(),
          senderId: m['sender_id'] as String,
          msgType: (m['msg_type'] as num).toInt(),
          content: m['content'] as String,
          sendState: MessageSendState.sentAck,
          createdAt: (m['created_at'] as num).toInt(),
        );
      }).toList();
      return (
        items: items,
        nextSeq: (data['next_seq'] as num?)?.toInt() ?? fromSeq,
        hasMore: (data['has_more'] as bool?) ?? false,
      );
    }

    return (fallbackSender: sendViaHttp, syncFetcher: syncSeq);
  }

  void registerConversation(String convId) {
    _watchedConvs.add(convId);
  }

  Future<void> connect({String networkKey = 'default'}) async {
    if (_disposed) return;
    try {
      await _transport.connect();
      reconnectPolicy.reset();
      final token = _tokenProvider != null ? await _tokenProvider() : null;
      final authFrame = BinaryFrame(
        type: FrameType.auth,
        payload:
            Uint8List.fromList(utf8.encode(jsonEncode({'token': token ?? ''}))),
      );
      await _transport.send(authFrame.encode());
      heartbeat.start(networkKey: networkKey);

      // 建连/重连成功后立刻对全部关注会话做一次轻量 Seq 水位对账补洞
      for (final cid in _watchedConvs) {
        unawaited(syncConversationGaps(cid));
      }
    } catch (_) {
      _scheduleReconnect();
    }
  }

  /// 系统切网或 App 切回前台时调用：立即清零退避计数并瞬时探活/重连
  Future<void> onNetworkOrLifecycleWakeup(
      {String networkKey = 'default'}) async {
    if (_disposed) return;
    reconnectPolicy.reset();
    _reconnectTimer?.cancel();
    if (_transport.isConnected) {
      await heartbeat.triggerImmediateProbe();
      for (final cid in _watchedConvs) {
        unawaited(syncConversationGaps(cid));
      }
    } else {
      await connect(networkKey: networkKey);
    }
  }

  /// 发送消息（Local-First 乐观上屏 + 双通道发送：长连优先，2.5s 无 ACK 秒切 HTTP/3 短连）
  Future<MessageEntity> sendMessage({
    required String convId,
    required String senderId,
    required String content,
    int msgType = 1,
    String? existingClientMsgId,
  }) async {
    _watchedConvs.add(convId);
    final nowMs = DateTime.now().millisecondsSinceEpoch;
    final clientMsgId = existingClientMsgId ?? Ulid.next(timestampMs: nowMs);

    final proto = SendMessageProto(
      clientMsgId: clientMsgId,
      convId: convId,
      senderId: senderId,
      msgType: msgType,
      content: content,
      clientCreatedAt: nowMs,
    );

    final msgEntity = MessageEntity(
      clientMsgId: clientMsgId,
      convId: convId,
      senderId: senderId,
      msgType: msgType,
      content: content,
      sendState: _qualityEngine.current.tier == NetworkTier.l0Offline
          ? MessageSendState.queued
          : MessageSendState.sending,
      createdAt: nowMs,
    );

    final outbox = OutboxMutationEntity(
      id: clientMsgId,
      entityType: 'message',
      entityId: clientMsgId,
      priority: RequestPriority.p0Realtime.level,
      payloadBytes: proto.encode(),
      status: _qualityEngine.current.tier == NetworkTier.l0Offline
          ? 'WAIT_NET'
          : 'PENDING',
      retryCount: 0,
      nextRetryAt: nowMs,
      createdAt: nowMs,
    );

    // 1. 原子落库：页面立刻 0ms 乐观渲染，崩溃也绝不丢消息
    await _db.saveLocalMessageWithOutbox(message: msgEntity, outbox: outbox);

    // 2. 非 L0 离线状态立即异步触发 P0 极速双通道投递（由统一在途表去重，错误安全收口）
    if (_qualityEngine.current.tier != NetworkTier.l0Offline) {
      unawaited(
        deliverMessageNow(proto).then<void>(
          (_) {},
          onError: (Object err, StackTrace _) async {
            if (_disposed) return;
            await _db.updateOutboxState(
              id: clientMsgId,
              status: 'WAIT_NET',
              nextRetryAt: DateTime.now().millisecondsSinceEpoch + 2000,
              lastError: err.toString(),
            );
            await _db.updateMessageState(clientMsgId, MessageSendState.queued);
          },
        ),
      );
    }
    return msgEntity;
  }

  /// 执行一次实际的双通道投递（实时发送与 OutboxWorker 共享同一份在途 Future，杜绝重复发帧与互相覆盖等待器）
  Future<SendMessageAckProto> deliverMessageNow(SendMessageProto proto) {
    final existing = _inFlightDeliveries[proto.clientMsgId];
    if (existing != null) {
      return existing;
    }

    final future = _deliverMessageInternal(proto);
    _inFlightDeliveries[proto.clientMsgId] = future;
    // 在独立微任务清理时捕获错误防止产生未处理二级 Future
    future.then<void>(
      (_) => _inFlightDeliveries.remove(proto.clientMsgId),
      onError: (Object _, StackTrace __) =>
          _inFlightDeliveries.remove(proto.clientMsgId),
    );
    return future;
  }

  Future<SendMessageAckProto> _deliverMessageInternal(
      SendMessageProto proto) async {
    await _db.tryClaimOutboxInFlight(proto.clientMsgId);
    await _db.updateMessageState(proto.clientMsgId, MessageSendState.sending);

    // 通道 1：如果处于非边缘直连且长连接存活，优先走极简二进制帧长连接
    if (_router.current.mode != RouteMode.edgeLan && _transport.isConnected) {
      final ackCompleter = Completer<SendMessageAckProto>();
      _pendingWsAcks[proto.clientMsgId] = ackCompleter;
      try {
        final frame = BinaryFrame(
          type: FrameType.msgSend,
          flags: FrameFlags.protobuf,
          payload: proto.encode(),
        );
        await _transport.send(frame.encode());
        final ack = await ackCompleter.future.timeout(wsAckTimeout);
        await _onMessageAcked(ack);
        return ack;
      } catch (_) {
        // 长连接发送失败或 2.5s 未返回 ACK：主动触发一次快探活检测是否假死，同时无缝降级 HTTP/3 短连！
        _pendingWsAcks.remove(proto.clientMsgId);
        unawaited(heartbeat.triggerImmediateProbe());
      }
    }

    // 通道 2：P0 高优先级 HTTP/3（或场站边缘内网）应急降级通道，携带相同 client_msg_id 严格幂等
    _httpFallbackCount++;
    final ack = await _scheduler.enqueue<SendMessageAckProto>(
      priority: RequestPriority.p0Realtime,
      dedupKey: 'msg_send:${proto.clientMsgId}',
      execute: () => _httpFallbackSender(proto),
    );
    await _onMessageAcked(ack);
    return ack;
  }

  Future<void> _onMessageAcked(SendMessageAckProto ack) async {
    // 边缘网关仅暂存尚未上云时，绝不标为云端已送达，保留跟踪记录待云端最终确认
    final isEdgeCustody = ack.edgeBuffered ||
        (ack.seq <= 0 && ack.serverMsgId.startsWith('edge_'));
    if (isEdgeCustody) {
      await _db.markMessageEdgeBuffered(
        clientMsgId: ack.clientMsgId,
        serverMsgId: ack.serverMsgId,
      );
      return;
    }

    await _db.markMessageAcked(
      clientMsgId: ack.clientMsgId,
      serverMsgId: ack.serverMsgId,
      seq: ack.seq,
    );
    if (ack.seq > 0) {
      final cursor = await _db.getCursor('conv:${ack.convId}');
      final lastSeq = cursor?.lastSeq ?? 0;
      if (ack.seq > lastSeq + 1) {
        // 自己发出消息拿到的 seq 出现跳跃，说明期间有其他人发了消息，立刻补洞！
        unawaited(syncConversationGaps(ack.convId));
      } else if (ack.seq == lastSeq + 1) {
        await _db.upsertCursor(
            scopeKey: 'conv:${ack.convId}', lastSeq: ack.seq);
      }
    }
  }

  /// Seq 游标增量补拉（循环拉取直至 hasMore == false）
  Future<int> syncConversationGaps(String convId, {int pageSize = 100}) async {
    if (_syncingConvs.contains(convId)) return 0;
    _syncingConvs.add(convId);
    var totalPulled = 0;

    try {
      final cursor = await _db.getCursor('conv:$convId');
      var fromSeq = cursor?.lastSeq ?? 0;

      while (true) {
        final page = await _scheduler.enqueue(
          priority: RequestPriority.p0Realtime,
          dedupKey: 'sync:$convId:$fromSeq',
          execute: () => _seqSyncFetcher(convId, fromSeq, pageSize),
        );
        if (page.items.isNotEmpty || page.nextSeq > fromSeq) {
          await _db.upsertSyncedMessages(
            page.items,
            convId: convId,
            nextSeq: page.nextSeq,
          );
          totalPulled += page.items.length;
          fromSeq = page.nextSeq;
        }
        if (!page.hasMore) break;
      }
      if (totalPulled > 0) _gapFillCount++;
    } catch (_) {
      // 弱网断连或引擎销毁时静默中止本轮补拉，保留本地游标待恢复再拉
    } finally {
      _syncingConvs.remove(convId);
    }
    return totalPulled;
  }

  void _onIncomingBinaryFrame(Uint8List raw) {
    BinaryFrame frame;
    try {
      frame = BinaryFrame.decode(raw);
    } catch (_) {
      return;
    }

    if (frame.type == FrameType.pong) {
      heartbeat.onPongReceived();
      return;
    }

    // 任意业务下行帧触发 Piggyback 心跳重置
    heartbeat.onBusinessTrafficActivity();

    if (frame.type == FrameType.msgAck) {
      final ack = (frame.flags & FrameFlags.protobuf) != 0
          ? SendMessageAckProto.decode(frame.payload)
          : _ackFromJson(frame.payload);
      final completer = _pendingWsAcks.remove(ack.clientMsgId);
      if (completer != null && !completer.isCompleted) {
        completer.complete(ack);
      } else {
        unawaited(_onMessageAcked(ack));
      }
      return;
    }

    if (frame.type == FrameType.msgPush) {
      final m = jsonDecode(utf8.decode(frame.payload)) as Map<String, dynamic>;
      final convId = m['conv_id'] as String;
      final incomingSeq = (m['seq'] as num).toInt();
      final msg = MessageEntity(
        clientMsgId: m['client_msg_id'] as String,
        serverMsgId: m['server_msg_id'] as String?,
        convId: convId,
        seq: incomingSeq,
        senderId: m['sender_id'] as String,
        msgType: (m['msg_type'] as num).toInt(),
        content: m['content'] as String,
        sendState: MessageSendState.sentAck,
        createdAt: (m['created_at'] as num).toInt(),
      );
      unawaited(_handlePushedMessageWithGapCheck(msg));
    }
  }

  Future<void> _handlePushedMessageWithGapCheck(MessageEntity msg) async {
    final cursor = await _db.getCursor('conv:${msg.convId}');
    final localSeq = cursor?.lastSeq ?? 0;
    final incomingSeq = msg.seq ?? 0;

    if (incomingSeq <= localSeq) {
      return; // 已同步过，天然去重
    }

    if (incomingSeq == localSeq + 1) {
      // 严格连续：直接落库并推进水位，零额外 RTT
      await _db.upsertSyncedMessages([msg],
          convId: msg.convId, nextSeq: incomingSeq);
    } else {
      // 出现空洞（如本地 102，收到 105）：暂不推进水位到 105，立刻触发补拉 103..105！
      await _db.upsertSyncedMessages([msg]);
      await syncConversationGaps(msg.convId);
    }
  }

  SendMessageAckProto _ackFromJson(Uint8List bytes) {
    final m = jsonDecode(utf8.decode(bytes)) as Map<String, dynamic>;
    return SendMessageAckProto(
      clientMsgId: m['client_msg_id'] as String,
      serverMsgId: m['server_msg_id'] as String,
      convId: m['conv_id'] as String,
      seq: (m['seq'] as num?)?.toInt() ?? 0,
      serverTimeMs: (m['server_time_ms'] as num?)?.toInt() ?? 0,
      deduplicated: (m['deduplicated'] as bool?) ?? false,
      edgeBuffered: (m['edge_buffered'] as bool?) ?? false,
    );
  }

  void _scheduleReconnect({bool immediate = false}) {
    if (_disposed) return;
    _reconnectTimer?.cancel();
    final delay = immediate
        ? const Duration(milliseconds: 200)
        : reconnectPolicy.nextDelay();
    _reconnectTimer = Timer(delay, () {
      if (!_disposed && _qualityEngine.current.tier != NetworkTier.l0Offline) {
        unawaited(connect());
      }
    });
  }

  /// 登出或账号切换时立即断开长连接并停止心跳/重连，保留引擎以便重新登录复用
  Future<void> disconnect() async {
    heartbeat.stop();
    _reconnectTimer?.cancel();
    _reconnectTimer = null;
    for (final completer in _pendingWsAcks.values) {
      if (!completer.isCompleted) {
        completer.completeError(StateError('WebSocket disconnected on logout'));
      }
    }
    _pendingWsAcks.clear();
    await _transport.close();
  }

  Future<void> dispose() async {
    _disposed = true;
    await disconnect();
    await _frameSub?.cancel();
  }
}
