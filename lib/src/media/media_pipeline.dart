import 'dart:convert';
import 'dart:io';
import 'dart:typed_data';
import 'package:flutter_image_compress/flutter_image_compress.dart';
import 'package:path/path.dart' as p;
import '../utils/isolate_worker.dart';
import '../utils/ulid.dart';

class PreparedMediaAsset {
  final String originalPath;
  final String uploadPath;
  final String thumbnailPath;
  final String thumbnailBase64Preview; // 2~10KB 超轻内联预览，随 P0 文本元数据秒发上屏
  final String sha256;
  final int uploadBytes;
  final int originalBytes;

  const PreparedMediaAsset({
    required this.originalPath,
    required this.uploadPath,
    required this.thumbnailPath,
    required this.thumbnailBase64Preview,
    required this.sha256,
    required this.uploadBytes,
    required this.originalBytes,
  });

  double get compressionSavingPct =>
      originalBytes <= 0 ? 0 : (1 - uploadBytes / originalBytes) * 100.0;
}

/// 三层渐进式媒体预处理管线
///
/// 1. 层一（2~10KB 缩略图）：长边 240px WebP Q35，随 P0 消息元数据秒发，对方 1s 内先看到预览；
/// 2. 层二（200~350KB 业务清晰图）：长边 1600px WebP Q75，将 6MB 手机原图体积砍掉 95%；
/// 3. 层三（可选原始高清图）：仅当用户勾选“原图/AI 微距缺陷分析”时保留原始文件传出。
class MediaPipeline {
  final ComputeIsolatePool _isolatePool;

  const MediaPipeline(
      {ComputeIsolatePool isolatePool = const ComputeIsolatePool()})
      : _isolatePool = isolatePool;

  Future<PreparedMediaAsset> prepareImageForFieldUpload(
    File sourceFile, {
    required Directory workDir,
    bool keepOriginalResolution = false,
  }) async {
    final originalBytes = await sourceFile.length();
    final stem = p.basenameWithoutExtension(sourceFile.path);
    // 每次预处理分配不可变唯一标识，防止不同目录同名照片（如 IMG_0001.jpg）在缓存目录互相覆盖
    final assetId = Ulid.next();
    final thumbPath = p.join(workDir.path, '${stem}_${assetId}_thumb.webp');
    final businessPath = p.join(workDir.path, '${stem}_${assetId}_field.webp');

    Uint8List thumbBytes;
    Uint8List uploadBytes;

    try {
      // 调用 iOS/Android 原生硬件编解码器，避免纯 Dart 解码大图 OOM
      final thumbOut = await FlutterImageCompress.compressWithFile(
        sourceFile.absolute.path,
        minWidth: 240,
        minHeight: 240,
        quality: 35,
        format: CompressFormat.webp,
      );
      thumbBytes = thumbOut != null
          ? Uint8List.fromList(thumbOut)
          : await sourceFile.readAsBytes();
      await File(thumbPath).writeAsBytes(thumbBytes, flush: true);

      if (keepOriginalResolution) {
        uploadBytes = await sourceFile.readAsBytes();
        await File(businessPath).writeAsBytes(uploadBytes, flush: true);
      } else {
        final bizOut = await FlutterImageCompress.compressWithFile(
          sourceFile.absolute.path,
          minWidth: 1600,
          minHeight: 1600,
          quality: 75,
          format: CompressFormat.webp,
        );
        uploadBytes = bizOut != null
            ? Uint8List.fromList(bizOut)
            : await sourceFile.readAsBytes();
        await File(businessPath).writeAsBytes(uploadBytes, flush: true);
      }
    } catch (_) {
      // 桌面测试或无原生插件环境降级直接读取原文件
      final fallback = await sourceFile.readAsBytes();
      thumbBytes = fallback.length > 4096
          ? Uint8List.sublistView(fallback, 0, 4096)
          : fallback;
      uploadBytes = fallback;
      await File(thumbPath).writeAsBytes(thumbBytes, flush: true);
      await File(businessPath).writeAsBytes(uploadBytes, flush: true);
    }

    final hash = await _isolatePool.computeSha256(uploadBytes);
    return PreparedMediaAsset(
      originalPath: sourceFile.path,
      uploadPath: businessPath,
      thumbnailPath: thumbPath,
      thumbnailBase64Preview: base64Encode(thumbBytes),
      sha256: hash,
      uploadBytes: uploadBytes.length,
      originalBytes: originalBytes,
    );
  }
}
