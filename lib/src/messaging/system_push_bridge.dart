import 'dart:async';
import 'resilient_message_engine.dart';

/// 系统级推送唤醒同步桥（APNs / FCM / 华为 HMS / 小米 / OPPO / vivo）
///
/// 后台/杀进程保活策略：
/// 离线期间不靠保活流氓耗电，而是接入各厂商系统级长连接推送。
/// 收到静默推送（content-available / high-priority data message）后，
/// 仅需携带 {conv_id, latest_seq}，由此桥接层唤醒 ResilientMessageEngine 按 Seq 增量补拉。
class SystemPushBridge {
  final ResilientMessageEngine _messageEngine;

  const SystemPushBridge(this._messageEngine);

  Future<int> onSilentPushReceived(Map<String, dynamic> payload) async {
    final convId = payload['conv_id']?.toString();
    if (convId == null || convId.isEmpty) return 0;
    return _messageEngine.syncConversationGaps(convId);
  }
}
