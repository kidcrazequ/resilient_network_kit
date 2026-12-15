import 'dart:typed_data';

/// 8 字节紧凑二进制帧协议（与 backend/protocol.py 字节级对齐）
///
/// 布局（Big-Endian）：
/// - Byte 0: Magic = 0xFA
/// - Byte 1: Version (高 4 bit = 1) | Flags (低 4 bit)
/// - Byte 2: FrameType
/// - Byte 3: Reserved = 0
/// - Byte 4..7: PayloadLength (uint32)
class FrameFlags {
  FrameFlags._();
  static const int none = 0x00;
  static const int zstdDict = 0x01;
  static const int gzip = 0x02;
  static const int protobuf = 0x04;
}

enum FrameType {
  auth(1),
  authAck(2),
  ping(3),
  pong(4),
  msgSend(5),
  msgAck(6),
  msgPush(7),
  syncNotify(8);

  const FrameType(this.code);
  final int code;

  static FrameType fromCode(int code) {
    for (final v in FrameType.values) {
      if (v.code == code) return v;
    }
    throw FormatException('Unknown FrameType code: $code');
  }
}

class BinaryFrame {
  static const int magic = 0xFA;
  static const int version = 1;
  static const int headerLength = 8;

  final FrameType type;
  final Uint8List payload;
  final int flags;

  const BinaryFrame({
    required this.type,
    required this.payload,
    this.flags = FrameFlags.none,
  });

  Uint8List encode() {
    final result = Uint8List(headerLength + payload.length);
    final view = ByteData.sublistView(result);
    view.setUint8(0, magic);
    view.setUint8(1, ((version & 0x0F) << 4) | (flags & 0x0F));
    view.setUint8(2, type.code);
    view.setUint8(3, 0);
    view.setUint32(4, payload.length, Endian.big);
    result.setRange(headerLength, result.length, payload);
    return result;
  }

  factory BinaryFrame.decode(Uint8List raw) {
    if (raw.length < headerLength) {
      throw FormatException('BinaryFrame too short: ${raw.length}');
    }
    final view = ByteData.sublistView(raw);
    final m = view.getUint8(0);
    if (m != magic) {
      throw FormatException(
          'Invalid BinaryFrame magic: 0x${m.toRadixString(16)}');
    }
    final verFlags = view.getUint8(1);
    final ver = (verFlags >> 4) & 0x0F;
    if (ver != version) {
      throw FormatException('Unsupported BinaryFrame version: $ver');
    }
    final flags = verFlags & 0x0F;
    final ftype = FrameType.fromCode(view.getUint8(2));
    final length = view.getUint32(4, Endian.big);
    if (raw.length < headerLength + length) {
      throw FormatException(
        'Truncated BinaryFrame: expected $length bytes, got ${raw.length - headerLength}',
      );
    }
    return BinaryFrame(
      type: ftype,
      flags: flags,
      payload: Uint8List.sublistView(raw, headerLength, headerLength + length),
    );
  }
}
