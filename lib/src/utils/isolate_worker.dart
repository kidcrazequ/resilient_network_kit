import 'dart:isolate';
import 'dart:typed_data';
import 'package:crypto/crypto.dart';

/// 独立后台 Isolate 计算隔离器
/// 弱网恢复瞬间（同步风暴）将编解码、SHA-256 大文件哈希、批量转换等 CPU 密集型任务
/// 从 UI 主线程彻底剥离，确保页面滚动与输入稳定保持 60/120fps。
class ComputeIsolatePool {
  const ComputeIsolatePool();

  Future<R> run<R>(R Function() task) => Isolate.run(task);

  Future<String> computeSha256(Uint8List bytes) {
    return Isolate.run(() => sha256.convert(bytes).toString());
  }
}
