import 'dart:convert';
import 'dart:typed_data';

/// 零外部 codegen 依赖的标准 Google Protobuf Wire Format 编解码器
/// 与 proto/field_sync.proto 及 backend/protocol.py 字段号 100% 字节级兼容。
class ProtoWriter {
  final BytesBuilder _buf = BytesBuilder(copy: false);

  void writeVarint(int fieldNo, int value) {
    if (value == 0) return;
    _writeRawVarint((fieldNo << 3) | 0);
    _writeRawVarint(value);
  }

  void writeBool(int fieldNo, bool value) {
    if (!value) return;
    writeVarint(fieldNo, 1);
  }

  void writeString(int fieldNo, String value) {
    if (value.isEmpty) return;
    final bytes = utf8.encode(value);
    _writeRawVarint((fieldNo << 3) | 2);
    _writeRawVarint(bytes.length);
    _buf.add(bytes);
  }

  void writeBytes(int fieldNo, Uint8List bytes) {
    if (bytes.isEmpty) return;
    _writeRawVarint((fieldNo << 3) | 2);
    _writeRawVarint(bytes.length);
    _buf.add(bytes);
  }

  void _writeRawVarint(int value) {
    var v = value;
    while (true) {
      final b = v & 0x7F;
      v = v >>> 7;
      if (v != 0) {
        _buf.addByte(b | 0x80);
      } else {
        _buf.addByte(b);
        break;
      }
    }
  }

  Uint8List toBytes() => _buf.toBytes();
}

class ProtoField {
  final int fieldNo;
  final int wireType;
  final int? varintValue;
  final Uint8List? bytesValue;

  const ProtoField({
    required this.fieldNo,
    required this.wireType,
    this.varintValue,
    this.bytesValue,
  });

  String get stringValue => bytesValue == null ? '' : utf8.decode(bytesValue!);
}

class ProtoReader {
  final Uint8List _buf;
  int _offset = 0;

  ProtoReader(this._buf);

  List<ProtoField> readAll() {
    final fields = <ProtoField>[];
    while (_offset < _buf.length) {
      final tag = _readVarint();
      final fieldNo = tag >>> 3;
      final wireType = tag & 0x07;
      if (wireType == 0) {
        fields.add(ProtoField(
          fieldNo: fieldNo,
          wireType: wireType,
          varintValue: _readVarint(),
        ));
      } else if (wireType == 1) {
        _offset += 8;
      } else if (wireType == 2) {
        final len = _readVarint();
        final slice = Uint8List.sublistView(_buf, _offset, _offset + len);
        _offset += len;
        fields.add(ProtoField(
          fieldNo: fieldNo,
          wireType: wireType,
          bytesValue: slice,
        ));
      } else {
        throw FormatException('Unsupported Protobuf wireType: $wireType');
      }
    }
    return fields;
  }

  int _readVarint() {
    var shift = 0;
    var result = 0;
    while (true) {
      if (_offset >= _buf.length) {
        throw const FormatException('Truncated Protobuf varint');
      }
      final b = _buf[_offset++];
      result |= (b & 0x7F) << shift;
      if ((b & 0x80) == 0) return result;
      shift += 7;
      if (shift > 63) {
        throw const FormatException('Protobuf varint overflow');
      }
    }
  }
}

/// 对应 proto/field_sync.proto 中的 SendMessageRequest
class SendMessageProto {
  final String clientMsgId;
  final String convId;
  final String senderId;
  final int msgType;
  final String content;
  final int clientCreatedAt;

  const SendMessageProto({
    required this.clientMsgId,
    required this.convId,
    required this.senderId,
    required this.msgType,
    required this.content,
    required this.clientCreatedAt,
  });

  Uint8List encode() {
    final w = ProtoWriter()
      ..writeString(1, clientMsgId)
      ..writeString(2, convId)
      ..writeString(3, senderId)
      ..writeVarint(4, msgType)
      ..writeString(5, content)
      ..writeVarint(6, clientCreatedAt);
    return w.toBytes();
  }

  factory SendMessageProto.decode(Uint8List data) {
    var clientMsgId = '';
    var convId = '';
    var senderId = '';
    var msgType = 1;
    var content = '';
    var clientCreatedAt = 0;

    for (final f in ProtoReader(data).readAll()) {
      switch (f.fieldNo) {
        case 1:
          clientMsgId = f.stringValue;
        case 2:
          convId = f.stringValue;
        case 3:
          senderId = f.stringValue;
        case 4:
          msgType = f.varintValue ?? 1;
        case 5:
          content = f.stringValue;
        case 6:
          clientCreatedAt = f.varintValue ?? 0;
      }
    }
    return SendMessageProto(
      clientMsgId: clientMsgId,
      convId: convId,
      senderId: senderId,
      msgType: msgType,
      content: content,
      clientCreatedAt: clientCreatedAt,
    );
  }
}

/// 对应 proto/field_sync.proto 中的 SendMessageAck
class SendMessageAckProto {
  final String clientMsgId;
  final String serverMsgId;
  final String convId;
  final int seq;
  final int serverTimeMs;
  final bool deduplicated;
  final bool edgeBuffered;

  const SendMessageAckProto({
    required this.clientMsgId,
    required this.serverMsgId,
    required this.convId,
    required this.seq,
    required this.serverTimeMs,
    required this.deduplicated,
    this.edgeBuffered = false,
  });

  Uint8List encode() {
    final w = ProtoWriter()
      ..writeString(1, clientMsgId)
      ..writeString(2, serverMsgId)
      ..writeString(3, convId)
      ..writeVarint(4, seq)
      ..writeVarint(5, serverTimeMs)
      ..writeBool(6, deduplicated)
      ..writeBool(7, edgeBuffered);
    return w.toBytes();
  }

  factory SendMessageAckProto.decode(Uint8List data) {
    var clientMsgId = '';
    var serverMsgId = '';
    var convId = '';
    var seq = 0;
    var serverTimeMs = 0;
    var deduplicated = false;
    var edgeBuffered = false;

    for (final f in ProtoReader(data).readAll()) {
      switch (f.fieldNo) {
        case 1:
          clientMsgId = f.stringValue;
        case 2:
          serverMsgId = f.stringValue;
        case 3:
          convId = f.stringValue;
        case 4:
          seq = f.varintValue ?? 0;
        case 5:
          serverTimeMs = f.varintValue ?? 0;
        case 6:
          deduplicated = (f.varintValue ?? 0) != 0;
        case 7:
          edgeBuffered = (f.varintValue ?? 0) != 0;
      }
    }
    return SendMessageAckProto(
      clientMsgId: clientMsgId,
      serverMsgId: serverMsgId,
      convId: convId,
      seq: seq,
      serverTimeMs: serverTimeMs,
      deduplicated: deduplicated,
      edgeBuffered: edgeBuffered,
    );
  }
}
