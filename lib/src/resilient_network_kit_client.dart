import 'dart:async';
import 'dart:io';
import 'package:connectivity_plus/connectivity_plus.dart';
import 'package:dio/dio.dart';
import 'package:flutter/services.dart';
import 'package:path/path.dart' as p;
import 'package:path_provider/path_provider.dart';

import 'auth/auth_session_manager.dart';
import 'media/cdn_image_optimizer.dart';
import 'media/chunked_resumable_uploader.dart';
import 'media/media_pipeline.dart';
import 'media/native_background_transfer.dart';
import 'messaging/resilient_message_engine.dart';
import 'messaging/system_push_bridge.dart';
import 'network/edge_cloud_router.dart';
import 'network/happy_eyeballs_connector.dart';
import 'network/http_dns_resolver.dart';
import 'network/native_http_client.dart';
import 'network/network_quality_engine.dart';
import 'network/qos_scheduler.dart';
import 'network/telemetry_collector.dart';
import 'protocol/zstd_dict_codec.dart';
import 'storage/app_database.dart';
import 'storage/storage_governance.dart';
import 'sync/bootstrap_sync_service.dart';
import 'sync/offline_pack_manager.dart';
import 'sync/outbox_sync_worker.dart';

/// 宿主 App 接入 `resilient_network_kit` 的统一配置项
///
/// 只需注入业务域名、可选边缘网关地址、Zstd 静态字典及自定义业务 Outbox 执行器即可开箱运行。
class ResilientNetworkConfig {
  final String cloudBaseUrl;
  final String uploadBaseUrl;
  final String? edgeBaseUrl;
  final String stationId;
  final String zstdDictId;
  final String? zstdDictAsset;
  final Uint8List? zstdDictBytes;
  final Map<String, List<String>> fallbackDnsPool;
  final Map<String, OutboxCustomExecutor> customOutboxExecutors;
  final List<String>? bootstrapConvIds;
  final bool enableNativeHttpAdapter;
  final bool enableWebSocket;
  final bool autoStartBackground;
  final FieldAppDatabase? overrideDb;
  final AuthSessionManager? overrideAuthManager;

  const ResilientNetworkConfig({
    required this.cloudBaseUrl,
    required this.uploadBaseUrl,
    this.edgeBaseUrl,
    this.stationId = 'WF-GANSU-01',
    this.zstdDictId = 'v1',
    this.zstdDictAsset =
        'packages/resilient_network_kit/assets/dicts/field_v1.dict',
    this.zstdDictBytes,
    this.fallbackDnsPool = const {},
    this.customOutboxExecutors = const {},
    this.bootstrapConvIds,
    this.enableNativeHttpAdapter = true,
    this.enableWebSocket = true,
    this.autoStartBackground = true,
    this.overrideDb,
    this.overrideAuthManager,
  });
}

/// 弱网与离线优先统一客户端 SDK 入口
class ResilientNetworkKit {
  final ResilientNetworkConfig config;
  final String stationId;
  final AuthSessionManager authManager;
  final FieldAppDatabase db;
  final StorageGovernanceService storageGovernance;
  final ZstdDictCodec zstdCodec;
  final NetworkQualityEngine qualityEngine;
  final NetworkQoSScheduler scheduler;
  final TelemetryCollector telemetry;
  final EdgeCloudRouter router;
  final HttpDnsResolver dnsResolver;
  final HappyEyeballsConnector happyEyeballs;
  final Dio apiDio;
  final Dio uploadDio;
  final NativeBackgroundTransferBridge backgroundTransferBridge;
  final ResilientMessageEngine messageEngine;
  final SystemPushBridge systemPushBridge;
  final OutboxSyncWorker outboxWorker;
  final BootstrapSyncService bootstrapSync;
  final OfflinePackManager offlinePackManager;
  final ChunkedResumableUploader uploader;
  final MediaPipeline mediaPipeline;
  final CdnImageUrlOptimizer cdnOptimizer;
  final Directory? mediaCacheDir;

  StreamSubscription<List<ConnectivityResult>>? _connSub;
  StreamSubscription<AuthSession?>? _authSub;
  StreamSubscription<AuthSession?>? _ownerSyncSub;

  ResilientNetworkKit._({
    required this.config,
    required this.stationId,
    required this.authManager,
    required this.db,
    required this.storageGovernance,
    required this.zstdCodec,
    required this.qualityEngine,
    required this.scheduler,
    required this.telemetry,
    required this.router,
    required this.dnsResolver,
    required this.happyEyeballs,
    required this.apiDio,
    required this.uploadDio,
    required this.backgroundTransferBridge,
    required this.messageEngine,
    required this.systemPushBridge,
    required this.outboxWorker,
    required this.bootstrapSync,
    required this.offlinePackManager,
    required this.uploader,
    required this.mediaPipeline,
    required this.cdnOptimizer,
    required this.mediaCacheDir,
  });

  static Future<ResilientNetworkKit> initialize(
      ResilientNetworkConfig config) async {
    final authManager = config.overrideAuthManager ?? AuthSessionManager();
    await authManager.loadFromSecureStore();
    final dbKey = await authManager.getOrCreateDatabaseKey();
    final deviceId = await authManager.getOrCreateDeviceId();

    final db = config.overrideDb ??
        await FieldAppDatabase.openPersistent(
          sqlCipherPassphrase: dbKey,
        );

    Directory? mediaCacheDir;
    try {
      final docDir = await getApplicationDocumentsDirectory();
      mediaCacheDir = Directory(p.join(docDir.path, 'field_media_cache'));
      if (!mediaCacheDir.existsSync()) {
        await mediaCacheDir.create(recursive: true);
      }
    } catch (_) {
      mediaCacheDir = null;
    }

    Uint8List? dictBytes = config.zstdDictBytes;
    if (dictBytes == null &&
        config.zstdDictAsset != null &&
        config.zstdDictAsset!.isNotEmpty) {
      try {
        final bd = await rootBundle.load(config.zstdDictAsset!);
        dictBytes = bd.buffer.asUint8List();
      } catch (_) {
        dictBytes = null;
      }
    }

    final zstdCodec =
        ZstdDictCodec(dictId: config.zstdDictId, dictBytes: dictBytes);
    final qualityEngine = NetworkQualityEngine();
    final scheduler = NetworkQoSScheduler(qualityEngine);
    final telemetry = TelemetryCollector(db: db, deviceId: deviceId);
    final storageGovernance = StorageGovernanceService(db: db);

    final router = EdgeCloudRouter(
      cloudBaseUrl: config.cloudBaseUrl,
      edgeBaseUrl: config.edgeBaseUrl,
      expectedStationId: config.stationId,
      qualityEngine: qualityEngine,
    );

    final apiUri = Uri.parse(config.cloudBaseUrl);
    final uploadUri = Uri.parse(config.uploadBaseUrl);
    final dnsResolver = HttpDnsResolver(
      db: db,
      builtinFallbackPool: config.fallbackDnsPool,
    );
    final happyEyeballs = HappyEyeballsConnector(dnsResolver: dnsResolver);

    final apiDio = NativeHttpClientFactory.create(
      baseUrl: config.cloudBaseUrl,
      qualityEngine: qualityEngine,
      zstdCodec: zstdCodec,
      telemetry: telemetry,
      authManager: authManager,
      stationId: config.stationId,
      quicHintHosts: [if (apiUri.host.isNotEmpty) apiUri.host],
      enableNativeAdapter: config.enableNativeHttpAdapter,
    );

    final uploadDio = NativeHttpClientFactory.create(
      baseUrl: config.uploadBaseUrl,
      authBaseUrl: config.cloudBaseUrl,
      qualityEngine: qualityEngine,
      zstdCodec: zstdCodec,
      telemetry: telemetry,
      authManager: authManager,
      stationId: config.stationId,
      quicHintHosts: [if (uploadUri.host.isNotEmpty) uploadUri.host],
      enableNativeAdapter: config.enableNativeHttpAdapter,
    );

    final wsUri = apiUri.replace(
      scheme: apiUri.scheme == 'https' ? 'wss' : 'ws',
      path: '/ws',
    );

    final adapters = ResilientMessageEngine.buildDioAdapters(apiDio, router);
    final messageEngine = ResilientMessageEngine(
      db: db,
      qualityEngine: qualityEngine,
      scheduler: scheduler,
      router: router,
      transport: WebSocketBinaryTransport(
        wsUri,
        happyEyeballs: happyEyeballs,
        tokenProvider: () => authManager.getValidAccessToken(),
      ),
      httpFallbackSender: adapters.fallbackSender,
      seqSyncFetcher: adapters.syncFetcher,
      tokenProvider: () => authManager.getValidAccessToken(),
    );

    final systemPushBridge = SystemPushBridge(messageEngine);
    final backgroundTransferBridge = NativeBackgroundTransferBridge();

    final outboxWorker = OutboxSyncWorker(
      db: db,
      qualityEngine: qualityEngine,
      scheduler: scheduler,
      router: router,
      dio: apiDio,
      messageEngine: messageEngine,
      authManager: authManager,
      customExecutors: config.customOutboxExecutors,
    );

    final bootstrapSync = BootstrapSyncService(
      db: db,
      apiDio: apiDio,
      qualityEngine: qualityEngine,
      scheduler: scheduler,
      router: router,
    );

    final offlinePackManager = OfflinePackManager(
      db: db,
      dio: apiDio,
      scheduler: scheduler,
      router: router,
    );

    final uploader = ChunkedResumableUploader(
      db: db,
      uploadDio: uploadDio,
      uploadBaseUrl: config.uploadBaseUrl,
      qualityEngine: qualityEngine,
      scheduler: scheduler,
      backgroundBridge: backgroundTransferBridge,
    );

    final kit = ResilientNetworkKit._(
      config: config,
      stationId: config.stationId,
      authManager: authManager,
      db: db,
      storageGovernance: storageGovernance,
      zstdCodec: zstdCodec,
      qualityEngine: qualityEngine,
      scheduler: scheduler,
      telemetry: telemetry,
      router: router,
      dnsResolver: dnsResolver,
      happyEyeballs: happyEyeballs,
      apiDio: apiDio,
      uploadDio: uploadDio,
      backgroundTransferBridge: backgroundTransferBridge,
      messageEngine: messageEngine,
      systemPushBridge: systemPushBridge,
      outboxWorker: outboxWorker,
      bootstrapSync: bootstrapSync,
      offlinePackManager: offlinePackManager,
      uploader: uploader,
      mediaPipeline: const MediaPipeline(),
      cdnOptimizer: const CdnImageUrlOptimizer(),
      mediaCacheDir: mediaCacheDir,
    );

    // 无论是否开启后台循环，始终把当前登录账号同步至本地数据库以严格隔离跨账号草稿与 Outbox，并在登出时断开长连接
    db.setActiveOwnerId(authManager.currentSession?.userId);
    kit._ownerSyncSub = authManager.stream.listen((session) {
      db.setActiveOwnerId(session?.userId);
      if (session == null) {
        unawaited(messageEngine.disconnect().catchError((_) {}));
      }
    });

    if (config.autoStartBackground) {
      kit.startBackgroundServices();
    }
    return kit;
  }

  /// 根据当前登录账号的场站授权集合解析生效场站（若配置默认场站无权限则回落到首个被授权场站）
  String get effectiveStationId {
    final allowed = authManager.currentSession?.allowedStationIds;
    if (allowed != null && allowed.isNotEmpty) {
      if (allowed.contains('*') || allowed.contains(stationId)) {
        return stationId;
      }
      return allowed.first;
    }
    return stationId;
  }

  List<String> get _convIds =>
      config.bootstrapConvIds ?? ['conv:$effectiveStationId:ops_group'];

  /// 将业务离线写操作入队至持久化 Outbox（配合 customOutboxExecutors 使用）
  Future<void> enqueueOutboxMutation({
    required String mutationId,
    required String entityType,
    required String entityId,
    required Uint8List payloadBytes,
    int priority = 1,
    String? dependsOnId,
    bool triggerDrain = true,
  }) async {
    await db.enqueueOutbox(OutboxMutationEntity(
      id: mutationId,
      entityType: entityType,
      entityId: entityId,
      priority: priority,
      payloadBytes: payloadBytes,
      dependsOnId: dependsOnId,
      status: 'PENDING',
      retryCount: 0,
      nextRetryAt: 0,
      createdAt: DateTime.now().millisecondsSinceEpoch,
      ownerId: authManager.currentSession?.userId ?? '',
    ));
    if (triggerDrain) {
      unawaited(outboxWorker.drainOnce());
    }
  }

  void startBackgroundServices() {
    unawaited(storageGovernance.runGovernance(mediaCacheDir: mediaCacheDir));
    unawaited(router.probeAndSelect());
    unawaited(dnsResolver.preResolveAll([
      Uri.parse(router.cloudBaseUrl).host,
      Uri.parse(uploader.uploadBaseUrl).host,
    ]));

    void syncAuthenticatedLoops(bool authenticated) {
      if (authenticated) {
        outboxWorker.start();
        telemetry.startAutoFlush(
          dio: apiDio,
          qualityEngine: qualityEngine,
          scheduler: scheduler,
        );
        unawaited(bootstrapSync.syncStationBootstrap(
          stationId: effectiveStationId,
          convIds: _allWatchedConvIds(),
        ));
        if (config.enableWebSocket) {
          unawaited(messageEngine.connect());
        }
      } else {
        outboxWorker.stop();
      }
    }

    syncAuthenticatedLoops(authManager.isAuthenticated);
    _authSub?.cancel();
    _authSub = authManager.stream.listen((session) {
      syncAuthenticatedLoops(session != null && session.isWithinOfflineGrace);
    });

    try {
      _connSub = Connectivity().onConnectivityChanged.listen((results) {
        final hasAnyTransport =
            results.any((r) => r != ConnectivityResult.none);
        if (!hasAnyTransport) {
          qualityEngine.markOsOffline();
        } else {
          qualityEngine.onNetworkInterfaceChanged();
          unawaited(onAppResumed());
        }
      });
    } catch (_) {}
  }

  List<String> _allWatchedConvIds() {
    final set = <String>{..._convIds, ...messageEngine.watchedConversations};
    return set.toList();
  }

  Future<void> onAppResumed() async {
    await router.probeAndSelect();
    if (!authManager.isAuthenticated) return;
    final allConvs = _allWatchedConvIds();
    await bootstrapSync.syncStationBootstrap(
      stationId: effectiveStationId,
      convIds: allConvs,
    );
    if (config.enableWebSocket) {
      await messageEngine.onNetworkOrLifecycleWakeup();
    } else {
      for (final cid in allConvs) {
        unawaited(messageEngine.syncConversationGaps(cid));
      }
    }
    await outboxWorker.drainOnce();
    await uploader.resumeAllIncomplete();
    unawaited(
      telemetry
          .flushIfGoodNetwork(dio: apiDio, qualityEngine: qualityEngine)
          .catchError((_) => 0),
    );
  }

  Future<int> handleRemoteSilentPush(Map<String, dynamic> payload) {
    return systemPushBridge.onSilentPushReceived(payload);
  }

  Future<void> dispose() async {
    await _connSub?.cancel();
    await _authSub?.cancel();
    await _ownerSyncSub?.cancel();
    outboxWorker.stop();
    telemetry.dispose();
    await messageEngine.dispose();
    apiDio.close(force: true);
    uploadDio.close(force: true);
    scheduler.dispose();
    router.dispose();
    qualityEngine.dispose();
    authManager.dispose();
    await db.close();
  }
}
