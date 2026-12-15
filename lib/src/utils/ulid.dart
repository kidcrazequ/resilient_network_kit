import 'dart:math';

/// 时间单调有序的 ULID 生成器（26 字符 Crockford Base32）
/// 用作全局幂等键（client_msg_id / idempotency_key / outbox_id）：
/// 1. 端侧离线生成零冲突；2. 按时间有序，利于 SQLite B-Tree 索引插入性能。
class Ulid {
  Ulid._();

  static const String _alphabet = '0123456789ABCDEFGHJKMNPQRSTVWXYZ';
  static final Random _rng = Random.secure();
  static int _lastTimeMs = 0;
  static final List<int> _lastRandom = List<int>.filled(16, 0);

  static String next({int? timestampMs}) {
    final now = timestampMs ?? DateTime.now().millisecondsSinceEpoch;
    final chars = List<String>.filled(26, '0');

    // 前 10 位：48-bit 毫秒时间戳
    var ts = now;
    for (var i = 9; i >= 0; i--) {
      chars[i] = _alphabet[ts & 0x1F];
      ts = ts >> 5;
    }

    // 后 16 位：80-bit 随机数（同毫秒内严格单调递增）
    if (now == _lastTimeMs) {
      for (var i = 15; i >= 0; i--) {
        if (_lastRandom[i] < 31) {
          _lastRandom[i]++;
          break;
        }
        _lastRandom[i] = 0;
      }
    } else {
      _lastTimeMs = now;
      for (var i = 0; i < 16; i++) {
        _lastRandom[i] = _rng.nextInt(32);
      }
    }

    for (var i = 0; i < 16; i++) {
      chars[10 + i] = _alphabet[_lastRandom[i]];
    }
    return chars.join();
  }
}
