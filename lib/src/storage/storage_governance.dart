import 'dart:io';
import 'app_database.dart';

class StorageGovernanceReport {
  final int removedMediaFiles;
  final int reclaimedBytes;
  final int prunedTelemetryRows;
  final bool walCheckpointed;

  const StorageGovernanceReport({
    required this.removedMediaFiles,
    required this.reclaimedBytes,
    required this.prunedTelemetryRows,
    required this.walCheckpointed,
  });
}

/// 本地存储容量与生命周期治理服务
///
/// 防止风电场站运维手机长期离线拍照运行半年后存储爆满：
/// 1. 媒体缓存目录 LRU 淘汰（默认上限 300MB），保护仍有未上传进度的本地文件绝不被误删；
/// 2. 清理已完成超过 7 天的临时缩略图/压缩中间文件；
/// 3. 遥测本地缓冲表超过 5000 条自动淘汰最旧记录；
/// 4. 定期执行 SQLite WAL TRUNCATE checkpoint 防止 `-wal` 文件无限膨胀。
class StorageGovernanceService {
  final FieldAppDatabase _db;
  final int maxMediaCacheBytes;
  final int maxTelemetryRows;
  final Duration completedFileTtl;

  const StorageGovernanceService({
    required FieldAppDatabase db,
    this.maxMediaCacheBytes = 300 * 1024 * 1024, // 300MB
    this.maxTelemetryRows = 5000,
    this.completedFileTtl = const Duration(days: 7),
  }) : _db = db;

  Future<StorageGovernanceReport> runGovernance(
      {Directory? mediaCacheDir}) async {
    var removedFiles = 0;
    var reclaimedBytes = 0;

    // 1. 保护所有尚未完成上传的本地文件路径，绝不误删待续传照片！
    final incomplete = await _db.getIncompleteMediaTransfers();
    final protectedPaths = <String>{
      for (final m in incomplete) m.localPath,
      for (final m in incomplete)
        if (m.thumbPath != null) m.thumbPath!,
    };

    if (mediaCacheDir != null && mediaCacheDir.existsSync()) {
      final cutoff = DateTime.now().subtract(completedFileTtl);
      final candidates = <({File file, int size, DateTime modified})>[];
      var totalBytes = 0;

      await for (final entity
          in mediaCacheDir.list(recursive: true, followLinks: false)) {
        if (entity is! File) continue;
        if (protectedPaths.contains(entity.path)) continue;
        final stat = await entity.stat();

        // 超过 TTL 的已完成缓存文件直接清理
        if (stat.modified.isBefore(cutoff)) {
          try {
            await entity.delete();
            removedFiles++;
            reclaimedBytes += stat.size;
            continue;
          } catch (_) {}
        }
        totalBytes += stat.size;
        candidates
            .add((file: entity, size: stat.size, modified: stat.modified));
      }

      // 超过 LRU 容量上限时，按最久未修改顺序淘汰
      if (totalBytes > maxMediaCacheBytes) {
        candidates.sort((a, b) => a.modified.compareTo(b.modified));
        for (final item in candidates) {
          if (totalBytes <= maxMediaCacheBytes) break;
          try {
            await item.file.delete();
            totalBytes -= item.size;
            removedFiles++;
            reclaimedBytes += item.size;
          } catch (_) {}
        }
      }
    }

    // 2. 遥测缓冲表上限裁剪 + WAL checkpoint 收缩
    final prunedTelemetry =
        await _db.pruneOldTelemetry(keepMax: maxTelemetryRows);
    await _db.runMaintenanceCheckpoint();

    return StorageGovernanceReport(
      removedMediaFiles: removedFiles,
      reclaimedBytes: reclaimedBytes,
      prunedTelemetryRows: prunedTelemetry,
      walCheckpointed: true,
    );
  }
}
