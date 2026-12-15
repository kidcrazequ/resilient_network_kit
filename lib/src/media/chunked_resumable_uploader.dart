import 'dart:async';
import 'dart:io';
import 'dart:math';
import 'dart:typed_data';
import 'package:crypto/crypto.dart' as crypto;
import 'package:dio/dio.dart';

import 'package:path/path.dart' as p;
import '../network/network_quality_engine.dart';
import '../network/qos_scheduler.dart';
import '../storage/app_database.dart';
import '../utils/isolate_worker.dart';
import '../utils/ulid.dart';
import 'native_background_transfer.dart';

class ChunkUploadResult {
  final String transferId;
  final String sha256;
  final String fileUrl;
  final bool instantHit;
  final int uploadedChunksCount;

  const ChunkUploadResult({
    required this.transferId,
    required this.sha256,
    required this.fileUrl,
    required this.instantHit,
    required this.uploadedChunksCount,
  });
}

/// 动态分片 + SHA-256 秒传去重 + SQLite 持久断点续传 + 原生后台续传委托上传器
///
/// 物理隔离：使用独立的 uploadDio 与 uploadBaseUrl（与核心消息/API 连接池完全隔离），
/// 并可选委托 NativeBackgroundTransferBridge（iOS NSURLSession 后台会话 / Android WorkManager）
/// 实现锁屏与杀进程后的系统级分片续传。
class ChunkedResumableUploader {
  final FieldAppDatabase _db;
  final Dio _uploadDio;
  final String uploadBaseUrl;
  final NetworkQualityEngine _qualityEngine;
  final NetworkQoSScheduler _scheduler;
  final ComputeIsolatePool _isolatePool;
  final NativeBackgroundTransferBridge? _backgroundBridge;

  final Map<String, Future<ChunkUploadResult>> _inFlightByTransferId = {};
  final Map<String, Future<ChunkUploadResult>> _inFlightBySha = {};

  ChunkedResumableUploader({
    required FieldAppDatabase db,
    required Dio uploadDio,
    required String uploadBaseUrl,
    required NetworkQualityEngine qualityEngine,
    required NetworkQoSScheduler scheduler,
    ComputeIsolatePool isolatePool = const ComputeIsolatePool(),
    NativeBackgroundTransferBridge? backgroundBridge,
  })  : _db = db,
        _uploadDio = uploadDio,
        uploadBaseUrl = uploadBaseUrl.replaceFirst(RegExp(r'/$'), ''),
        _qualityEngine = qualityEngine,
        _scheduler = scheduler,
        _isolatePool = isolatePool,
        _backgroundBridge = backgroundBridge;

  /// 按当前网络等级选择动态 Chunk 大小
  static int selectDynamicChunkSize(NetworkTier tier) {
    return switch (tier) {
      NetworkTier.l0Offline => 64 * 1024,
      NetworkTier.l1ExtremeWeak => 64 * 1024,
      NetworkTier.l2Weak => 64 * 1024, // 64KB 提高弱网单片到达率
      NetworkTier.l3Good => 512 * 1024, // 512KB 充分利用良好带宽
    };
  }

  /// 流式计算大文件 SHA-256（超过 4MB 走流式摘要，避免整文件一次性常驻堆内存）
  Future<String> _computeFileSha256(File file, int totalBytes) async {
    if (totalBytes <= 4 * 1024 * 1024) {
      final bytes = await file.readAsBytes();
      return _isolatePool.computeSha256(bytes);
    }
    final digest = await crypto.sha256.bind(file.openRead()).first;
    return digest.toString();
  }

  /// 创建或续传一个大文件（支持通过 existingTransferId 跨进程重启续传；
  /// 前台上传与后台 resumeAllIncomplete 重叠唤醒时严格共享同一在途任务，避免重复发片）
  Future<ChunkUploadResult> uploadFile(
    File file, {
    String? existingTransferId,
    String? thumbPath,
    String contentType = 'application/octet-stream',
    void Function(double progress, int doneChunks, int totalChunks)? onProgress,
    CancelToken? cancelToken,
  }) async {
    final transferId = existingTransferId ?? Ulid.next();
    final runningById = _inFlightByTransferId[transferId];
    if (runningById != null) {
      return runningById;
    }

    final totalBytes = await file.length();
    final sha256Hex = await _computeFileSha256(file, totalBytes);

    final runningBySha = _inFlightBySha[sha256Hex];
    if (runningBySha != null) {
      // 仅共享物理文件上传通道不重复发 PUT；每个独立逻辑 transferId 必须独立校验、落库 COMPLETED 并返回自身任务号 (R19)
      final follower = _joinSharedPhysicalUpload(
        sharedUpload: runningBySha,
        file: file,
        transferId: transferId,
        existingTransferId: existingTransferId,
        totalBytes: totalBytes,
        sha256Hex: sha256Hex,
        thumbPath: thumbPath,
        onProgress: onProgress,
      );
      _inFlightByTransferId[transferId] = follower;
      void cleanupFollower() {
        if (identical(_inFlightByTransferId[transferId], follower)) {
          _inFlightByTransferId.remove(transferId);
        }
      }

      follower.then<void>(
        (_) => cleanupFollower(),
        onError: (Object _, StackTrace __) => cleanupFollower(),
      );
      return follower;
    }

    final future = _uploadFileInternal(
      file: file,
      transferId: transferId,
      existingTransferId: existingTransferId,
      totalBytes: totalBytes,
      sha256Hex: sha256Hex,
      thumbPath: thumbPath,
      contentType: contentType,
      onProgress: onProgress,
      cancelToken: cancelToken,
    );

    _inFlightByTransferId[transferId] = future;
    _inFlightBySha[sha256Hex] = future;
    void cleanup() {
      if (identical(_inFlightByTransferId[transferId], future)) {
        _inFlightByTransferId.remove(transferId);
      }
      if (identical(_inFlightBySha[sha256Hex], future)) {
        _inFlightBySha.remove(sha256Hex);
      }
    }

    future.then<void>(
      (_) => cleanup(),
      onError: (Object _, StackTrace __) => cleanup(),
    );
    return future;
  }

  Future<ChunkUploadResult> _joinSharedPhysicalUpload({
    required Future<ChunkUploadResult> sharedUpload,
    required File file,
    required String transferId,
    required String? existingTransferId,
    required int totalBytes,
    required String sha256Hex,
    required String? thumbPath,
    required void Function(double progress, int doneChunks, int totalChunks)?
        onProgress,
  }) async {
    final record = existingTransferId != null
        ? await _db.getMediaTransfer(existingTransferId)
        : null;
    if (record != null &&
        record.sha256.isNotEmpty &&
        record.sha256 != sha256Hex) {
      throw StateError(
        'Media integrity mismatch for transfer $transferId: expected ${record.sha256}, found $sha256Hex',
      );
    }
    final shared = await sharedUpload;
    final desiredChunkSize = record?.chunkSize ??
        selectDynamicChunkSize(_qualityEngine.current.tier);
    final totalChunks = record?.totalChunks ??
        max(1, (totalBytes + desiredChunkSize - 1) ~/ desiredChunkSize);
    final ownerId = record?.ownerId.isNotEmpty == true
        ? record!.ownerId
        : (_db.activeOwnerId ?? '');
    await _db.upsertMediaTransfer(MediaTransferEntity(
      transferId: transferId,
      sha256: sha256Hex,
      localPath: record?.localPath ?? file.path,
      thumbPath: thumbPath ?? record?.thumbPath,
      uploadId: record?.uploadId,
      totalBytes: totalBytes,
      chunkSize: desiredChunkSize,
      totalChunks: totalChunks,
      uploadedChunks: {for (var i = 0; i < totalChunks; i++) i},
      status: 'COMPLETED',
      serverFileUrl: shared.fileUrl,
      updatedAt: DateTime.now().millisecondsSinceEpoch,
      ownerId: ownerId,
    ));
    onProgress?.call(1.0, totalChunks, totalChunks);
    return ChunkUploadResult(
      transferId: transferId,
      sha256: sha256Hex,
      fileUrl: shared.fileUrl,
      instantHit: true,
      uploadedChunksCount: 0,
    );
  }

  Future<ChunkUploadResult> _uploadFileInternal({
    required File file,
    required String transferId,
    required String? existingTransferId,
    required int totalBytes,
    required String sha256Hex,
    required String? thumbPath,
    required String contentType,
    required void Function(double progress, int doneChunks, int totalChunks)?
        onProgress,
    required CancelToken? cancelToken,
  }) async {
    var record = existingTransferId != null
        ? await _db.getMediaTransfer(existingTransferId)
        : null;
    if (record != null &&
        record.sha256.isNotEmpty &&
        record.sha256 != sha256Hex) {
      // 磁盘文件内容已被意外篡改或覆盖，立即拒绝续传，绝不上传错误照片
      await _db.upsertMediaTransfer(MediaTransferEntity(
        transferId: record.transferId,
        sha256: record.sha256,
        localPath: record.localPath,
        thumbPath: record.thumbPath,
        uploadId: record.uploadId,
        totalBytes: record.totalBytes,
        chunkSize: record.chunkSize,
        totalChunks: record.totalChunks,
        uploadedChunks: record.uploadedChunks,
        status: 'FAILED',
        serverFileUrl: null,
        updatedAt: DateTime.now().millisecondsSinceEpoch,
        ownerId: record.ownerId,
      ));
      throw StateError(
        'Media integrity mismatch for transfer $transferId: expected ${record.sha256}, found $sha256Hex',
      );
    }

    final desiredChunkSize = record?.chunkSize ??
        selectDynamicChunkSize(_qualityEngine.current.tier);
    final estimatedChunks =
        max(1, (totalBytes + desiredChunkSize - 1) ~/ desiredChunkSize);
    final ownerId = record?.ownerId.isNotEmpty == true
        ? record!.ownerId
        : (_db.activeOwnerId ?? '');

    // 0. 发起网络初始化前先将传输任务持久化至 SQLite（PENDING_INIT），
    //    即使当下处于 L0 零信号或 App 立刻被杀，重启后 resumeAllIncomplete 与容量治理白名单都能找到该照片。
    if (record == null) {
      record = MediaTransferEntity(
        transferId: transferId,
        sha256: sha256Hex,
        localPath: file.path,
        thumbPath: thumbPath,
        uploadId: null,
        totalBytes: totalBytes,
        chunkSize: desiredChunkSize,
        totalChunks: estimatedChunks,
        uploadedChunks: const {},
        status: 'PENDING_INIT',
        updatedAt: DateTime.now().millisecondsSinceEpoch,
        ownerId: ownerId,
      );
      await _db.upsertMediaTransfer(record);
    }

    // 1. 初始化/查询秒传与断点进度（走独立上传连接池 uploadDio + P2 调度队列，绝不阻塞 P0 文字）
    final initResp = await _scheduler.enqueue<Response<dynamic>>(
      priority: RequestPriority.p2Media,
      dedupKey: 'media_init:$sha256Hex',
      cancelToken: cancelToken,
      execute: () => _uploadDio.post<dynamic>(
        '$uploadBaseUrl/v1/media/init',
        data: {
          'sha256': sha256Hex,
          'filename': file.uri.pathSegments.last,
          'total_bytes': totalBytes,
          'chunk_size': desiredChunkSize,
          'content_type': contentType,
        },
        cancelToken: cancelToken,
        options: Options(extra: {'channel': 'upload_pool'}),
      ),
    );

    final initData = initResp.data as Map<String, dynamic>;
    final nowMs = DateTime.now().millisecondsSinceEpoch;

    // 命中 SHA-256 秒传！0 字节传输直接完成
    if (initData['instant_hit'] == true) {
      final url = initData['file_url'] as String;
      await _db.upsertMediaTransfer(MediaTransferEntity(
        transferId: transferId,
        sha256: sha256Hex,
        localPath: file.path,
        thumbPath: thumbPath,
        uploadId: null,
        totalBytes: totalBytes,
        chunkSize: desiredChunkSize,
        totalChunks: 1,
        uploadedChunks: const {0},
        status: 'COMPLETED',
        serverFileUrl: url,
        updatedAt: nowMs,
        ownerId: ownerId,
      ));
      onProgress?.call(1.0, 1, 1);
      return ChunkUploadResult(
        transferId: transferId,
        sha256: sha256Hex,
        fileUrl: url,
        instantHit: true,
        uploadedChunksCount: 0,
      );
    }

    final uploadId = initData['upload_id'] as String;
    final chunkSize = (initData['chunk_size'] as num).toInt();
    final totalChunks = (initData['total_chunks'] as num).toInt();
    final serverDone =
        ((initData['uploaded_chunks'] as List<dynamic>?) ?? const [])
            .map((e) => (e as num).toInt())
            .toSet();
    // 以服务端针对当前 uploadId 返回的权威已落盘片号为准；
    // 若服务端新建了 uploadId（旧会话已过期或丢失），绝不能继承旧本地记录中的片号。
    final doneChunks = <int>{...serverDone};

    record = MediaTransferEntity(
      transferId: transferId,
      sha256: sha256Hex,
      localPath: file.path,
      thumbPath: thumbPath,
      uploadId: uploadId,
      totalBytes: totalBytes,
      chunkSize: chunkSize,
      totalChunks: totalChunks,
      uploadedChunks: doneChunks,
      status: 'UPLOADING',
      updatedAt: nowMs,
      ownerId: ownerId,
    );
    await _db.upsertMediaTransfer(record);

    var newlyUploaded = 0;

    // 2. 逐片按偏移随机读并续传缺失分片，每片独立校验落盘，避免大文件常驻内存
    final raf = await file.open(mode: FileMode.read);
    try {
      for (var idx = 0; idx < totalChunks; idx++) {
        if (doneChunks.contains(idx)) continue;

        final start = idx * chunkSize;
        final end = min(start + chunkSize, totalBytes);
        await raf.setPosition(start);
        final chunkBytes = await raf.read(end - start);

        await _scheduler.enqueue<Response<dynamic>>(
          priority: RequestPriority.p2Media,
          cancelToken: cancelToken,
          execute: () => _uploadDio.put<dynamic>(
            '$uploadBaseUrl/v1/media/$uploadId/chunk/$idx',
            data: chunkBytes,
            cancelToken: cancelToken,
            options: Options(
              headers: {'Content-Type': 'application/octet-stream'},
              extra: {
                'disableRequestCompression': true, // 媒体分片已是压缩二进制，不做重复压缩
                '_uploadBytes': chunkBytes.length,
                'channel': 'upload_pool',
              },
            ),
          ),
        );

        doneChunks.add(idx);
        newlyUploaded++;
        await _db.upsertMediaTransfer(MediaTransferEntity(
          transferId: transferId,
          sha256: sha256Hex,
          localPath: file.path,
          thumbPath: thumbPath,
          uploadId: uploadId,
          totalBytes: totalBytes,
          chunkSize: chunkSize,
          totalChunks: totalChunks,
          uploadedChunks: Set<int>.from(doneChunks),
          status: 'UPLOADING',
          updatedAt: DateTime.now().millisecondsSinceEpoch,
          ownerId: ownerId,
        ));
        onProgress?.call(
            doneChunks.length / totalChunks, doneChunks.length, totalChunks);
      }
    } finally {
      await raf.close();
    }

    // 3. 通知服务端合并分片并做全文件 SHA-256 完整性校验
    final completeResp = await _scheduler.enqueue<Response<dynamic>>(
      priority: RequestPriority.p2Media,
      cancelToken: cancelToken,
      execute: () => _uploadDio.post<dynamic>(
        '$uploadBaseUrl/v1/media/$uploadId/complete',
        cancelToken: cancelToken,
        options: Options(extra: {'channel': 'upload_pool'}),
      ),
    );
    final completeData = completeResp.data as Map<String, dynamic>;
    final finalUrl = completeData['file_url'] as String;

    await _db.upsertMediaTransfer(MediaTransferEntity(
      transferId: transferId,
      sha256: sha256Hex,
      localPath: file.path,
      thumbPath: thumbPath,
      uploadId: uploadId,
      totalBytes: totalBytes,
      chunkSize: chunkSize,
      totalChunks: totalChunks,
      uploadedChunks: Set<int>.from(doneChunks),
      status: 'COMPLETED',
      serverFileUrl: finalUrl,
      updatedAt: DateTime.now().millisecondsSinceEpoch,
      ownerId: ownerId,
    ));

    return ChunkUploadResult(
      transferId: transferId,
      sha256: sha256Hex,
      fileUrl: finalUrl,
      instantHit: false,
      uploadedChunksCount: newlyUploaded,
    );
  }

  /// 将缺失分片落地为临时片文件并委托 OS 原生后台守护进程（iOS NSURLSession / Android WorkManager）接管续传
  Future<int> delegateRemainingToNativeBackground({
    required File file,
    required String uploadId,
    required int chunkSize,
    required Set<int> doneChunks,
    required Directory chunkWorkDir,
    Map<String, String> authHeaders = const {},
  }) async {
    if (_backgroundBridge == null) return 0;
    final bytes = await file.readAsBytes();
    final totalChunks = (bytes.length + chunkSize - 1) ~/ chunkSize;
    var scheduled = 0;
    for (var idx = 0; idx < totalChunks; idx++) {
      if (doneChunks.contains(idx)) continue;
      final start = idx * chunkSize;
      final end = min(start + chunkSize, bytes.length);
      final partName = '${uploadId}_chunk_$idx.part';
      final partFile = File(p.join(chunkWorkDir.path, partName));
      await partFile.writeAsBytes(Uint8List.sublistView(bytes, start, end),
          flush: true);

      final enqueued = await _backgroundBridge.enqueueBackgroundChunkUpload(
        uploadUrl: '$uploadBaseUrl/v1/media/$uploadId/chunk/$idx',
        chunkFilename: partName,
        directoryPath: chunkWorkDir.path,
        taskId: '$uploadId:$idx',
        headers: {'Content-Type': 'application/octet-stream', ...authHeaders},
      );
      if (enqueued) scheduled++;
    }
    return scheduled;
  }

  /// App 冷启动或网络恢复至 L2/L3 时自动续传所有中断的大文件
  Future<int> resumeAllIncomplete() async {
    if (_qualityEngine.current.tier == NetworkTier.l0Offline ||
        _qualityEngine.current.tier == NetworkTier.l1ExtremeWeak) {
      return 0;
    }
    final pending = await _db.getIncompleteMediaTransfers();
    var completed = 0;
    for (final item in pending) {
      if (item.ownerId.isNotEmpty &&
          _db.activeOwnerId != null &&
          _db.activeOwnerId!.isNotEmpty &&
          item.ownerId != _db.activeOwnerId) {
        continue;
      }
      final active = _inFlightByTransferId[item.transferId];
      if (active != null) {
        try {
          await active;
          completed++;
        } catch (_) {}
        continue;
      }
      final f = File(item.localPath);
      if (!f.existsSync()) continue;
      try {
        await uploadFile(f,
            existingTransferId: item.transferId, thumbPath: item.thumbPath);
        completed++;
      } catch (_) {
        // 保留当前已传分片进度，等下次网络窗口续传
      }
    }
    return completed;
  }
}
