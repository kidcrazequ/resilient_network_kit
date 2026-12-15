import 'dart:async';
import 'package:background_downloader/background_downloader.dart';

/// 系统级原生后台传输桥接（防锁屏/杀进程中断大文件上传）
///
/// 底层能力：
/// - iOS：自动委托系统原生 NSURLSessionConfiguration.background 守护进程执行上传，
///   即便 Flutter 引擎已被挂起或杀掉，出塔筒恢复信号后仍由系统自动续传完毕并回调唤醒 App；
/// - Android：底层接入 WorkManager（自动绑定网络连通约束 + 通知栏进度），断网休眠不耗电。
class NativeBackgroundTransferBridge {
  bool _configured = false;

  Future<void> ensureInitialized() async {
    if (_configured) return;
    await FileDownloader().configure(
      globalConfig: [
        (Config.requestTimeout, const Duration(seconds: 60)),
        (Config.holdingQueue, (2, 1, 2)), // 限制后台大文件并发，防抢占前台带宽
      ],
      androidConfig: [
        (Config.useCacheDir, Config.whenAble),
      ],
      iOSConfig: [
        (Config.localize, {'Cancel': '取消'}),
      ],
    );
    _configured = true;
  }

  /// 将单个已切片文件委托给 OS 原生后台守护进程上传
  Future<bool> enqueueBackgroundChunkUpload({
    required String uploadUrl,
    required String chunkFilename,
    required String directoryPath,
    required String taskId,
    Map<String, String> headers = const {},
    bool wifiOnly = false,
  }) async {
    await ensureInitialized();
    final task = UploadTask(
      taskId: taskId,
      url: uploadUrl,
      filename: chunkFilename,
      directory: directoryPath,
      baseDirectory: BaseDirectory.applicationDocuments,
      httpRequestMethod: 'PUT',
      headers: headers,
      post: 'binary',
      requiresWiFi: wifiOnly,
      retries: 5,
      updates: Updates.statusAndProgress,
    );
    return FileDownloader().enqueue(task);
  }
}
