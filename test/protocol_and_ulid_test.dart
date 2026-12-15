import 'dart:convert';
import 'dart:io';
import 'dart:typed_data';
import 'package:flutter_test/flutter_test.dart';

import 'package:resilient_network_kit/resilient_network_kit.dart';

void main() {
  group('ULID & 协议编解码单元测试', () {
    test('ULID 生成 26 字符且同毫秒内严格单调递增', () {
      const fixedTs = 1797240000123;
      final ids = List.generate(20, (_) => Ulid.next(timestampMs: fixedTs));
      for (final id in ids) {
        expect(id.length, 26);
      }
      for (var i = 1; i < ids.length; i++) {
        expect(ids[i].compareTo(ids[i - 1]) > 0, isTrue);
      }
    });

    test('8 字节 BinaryFrame 编码与解码完整还原', () {
      final payload = Uint8List.fromList(utf8.encode('wind-turbine-01'));
      final frame = BinaryFrame(
        type: FrameType.msgSend,
        flags: FrameFlags.protobuf | FrameFlags.zstdDict,
        payload: payload,
      );
      final encoded = frame.encode();
      expect(encoded.length, 8 + payload.length);

      final decoded = BinaryFrame.decode(encoded);
      expect(decoded.type, FrameType.msgSend);
      expect(decoded.flags, FrameFlags.protobuf | FrameFlags.zstdDict);
      expect(decoded.payload, payload);
    });

    test('Protobuf Wire 编解码器精确还原 SendMessage 与 SendMessageAck', () {
      const req = SendMessageProto(
        clientMsgId: '01JF9X000001K8M2N4P6Q8ABCD',
        convId: 'conv:WF-GANSU-01:ops_group',
        senderId: 'op_zhangwei',
        msgType: 1,
        content: '2号风机变桨电池电压偏低，已登塔排查',
        clientCreatedAt: 1797240000500,
      );
      final wire = req.encode();
      final decoded = SendMessageProto.decode(wire);
      expect(decoded.clientMsgId, req.clientMsgId);
      expect(decoded.convId, req.convId);
      expect(decoded.senderId, req.senderId);
      expect(decoded.msgType, req.msgType);
      expect(decoded.content, req.content);
      expect(decoded.clientCreatedAt, req.clientCreatedAt);

      const ack = SendMessageAckProto(
        clientMsgId: '01JF9X000001K8M2N4P6Q8ABCD',
        serverMsgId: 'srv_8899aabb',
        convId: 'conv:WF-GANSU-01:ops_group',
        seq: 105,
        serverTimeMs: 1797240000999,
        deduplicated: true,
      );
      final ackDecoded = SendMessageAckProto.decode(ack.encode());
      expect(ackDecoded.seq, 105);
      expect(ackDecoded.deduplicated, isTrue);
      expect(ackDecoded.serverMsgId, 'srv_8899aabb');
    });

    test('ZstdDictCodec 压缩并完整还原场站小包（原生 Zstd 或自动降级 Gzip）', () {
      final dictFile = File('assets/dicts/field_v1.dict');
      final dictBytes =
          dictFile.existsSync() ? dictFile.readAsBytesSync() : null;
      final codec = ZstdDictCodec(dictId: 'v1', dictBytes: dictBytes);

      final raw = Uint8List.fromList(utf8.encode(jsonEncode({
        'client_msg_id': '01JF9X000001K8M2N4P6Q8',
        'conv_id': 'conv:WF-GANSU-01:ops_group',
        'sender_id': 'op_zhangwei',
        'content': '[WF-GANSU-01-WTG-002] 变桨系统1号电池电压偏低，当前风速 10.4m/s，准备登塔检查。',
        'client_created_at': 1797240000000,
      })));

      final compressed = codec.compress(raw);
      expect(compressed.bytes.length, lessThan(raw.length));
      final restored = codec.decompress(
        compressed.bytes,
        contentEncoding: compressed.contentEncoding,
        responseDictId: compressed.dictId,
      );
      expect(restored, raw);
    });

    test('ZstdDictCodec 兼容 NSURLSession/Cronet 透明解压后保留 Content-Encoding 头的场景',
        () {
      final codec = ZstdDictCodec();
      final plainJson =
          Uint8List.fromList(utf8.encode('{"user_id":"op_admin","ok":true}'));
      final outGzip = codec.decompress(plainJson, contentEncoding: 'gzip');
      expect(outGzip, plainJson);
      final outZstd = codec.decompress(plainJson,
          contentEncoding: 'zstd', responseDictId: 'v1');
      expect(outZstd, plainJson);
    });
  });
}
