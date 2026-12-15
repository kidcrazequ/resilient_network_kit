import 'dart:async';
import 'dart:convert';
import 'dart:io';
import 'dart:typed_data';

import 'package:dio/dio.dart';
import 'package:flutter_test/flutter_test.dart';
import 'package:resilient_network_kit/resilient_network_kit.dart';

AuthSession _userSession(String id, {int? expiresAtMs}) => AuthSession(
      userId: id,
      displayName: id,
      allowedStationIds: const ['WF-GANSU-01'],
      accessToken: 'tok-$id',
      refreshToken: 'ref-$id',
      accessExpiresAtMs:
          expiresAtMs ?? (DateTime.now().millisecondsSinceEpoch + 300000),
      offlineGraceUntilMs: DateTime.now().millisecondsSinceEpoch + 900000,
    );

void main() {
  group('二次代码审查 SDK 核心回归测试 (T05/T06/T07/T11/T13/T14/T16/T18)', () {
    test('T05：刷新期间切账号不得把旧账号 Token 返回给等待者', () async {
      final started = Completer<void>();
      final reply = Completer<AuthSession>();
      final auth = AuthSessionManager(
        store: InMemorySecureStore(),
        tokenRefresher: (_) async {
          started.complete();
          return reply.future;
        },
      );
      addTearDown(auth.dispose);

      await auth.setSession(_userSession('A'));
      final waiting = auth.getValidAccessToken(forceRefresh: true);
      await started.future;
      await auth.logout();
      await auth.setSession(_userSession('B'));
      reply.complete(_userSession('A'));

      final tok = await waiting;
      expect(tok, isNull);
    });

    test('T06：切换账号后 Outbox 仅执行当前登录用户自己的任务', () async {
      final auth = AuthSessionManager(store: InMemorySecureStore());
      await auth.setSession(_userSession('A'));
      String? ranAs;
      late ResilientNetworkKit kit;
      kit = await ResilientNetworkKit.initialize(
        ResilientNetworkConfig(
          cloudBaseUrl: 'http://127.0.0.1:9',
          uploadBaseUrl: 'http://127.0.0.1:9',
          stationId: 'WF-GANSU-01',
          zstdDictAsset: null,
          enableNativeHttpAdapter: false,
          enableWebSocket: false,
          autoStartBackground: false,
          overrideDb: await FieldAppDatabase.openInMemory(),
          overrideAuthManager: auth,
          customOutboxExecutors: {
            'draft': (_) async {
              ranAs = kit.authManager.currentUserId;
            },
          },
        ),
      );
      addTearDown(kit.dispose);

      await kit.enqueueOutboxMutation(
        mutationId: 'm-owner-a',
        entityType: 'draft',
        entityId: 'ORD-1',
        payloadBytes: Uint8List.fromList([1]),
        triggerDrain: false,
      );

      await auth.logout();
      await auth.setSession(_userSession('B'));
      final drained = await kit.outboxWorker.drainOnce();
      expect(drained, 0);
      expect(ranAs, isNull);
    });

    test('T07：不同目录的同名照片预处理输出不可变唯一路径，绝不互相覆盖', () async {
      final root = await Directory.systemTemp.createTemp('sdk-media-t07-');
      addTearDown(() => root.delete(recursive: true));
      final cache = await Directory('${root.path}/cache').create();
      final f1 =
          await File('${root.path}/a/IMG_0001.jpg').create(recursive: true);
      final f2 =
          await File('${root.path}/b/IMG_0001.jpg').create(recursive: true);
      await f1.writeAsBytes(utf8.encode('photo-one'));
      await f2.writeAsBytes(utf8.encode('photo-two'));

      const pipeline = MediaPipeline();
      final p1 = await pipeline.prepareImageForFieldUpload(
        f1,
        workDir: cache,
        keepOriginalResolution: true,
      );
      final p2 = await pipeline.prepareImageForFieldUpload(
        f2,
        workDir: cache,
        keepOriginalResolution: true,
      );

      expect(p1.uploadPath, isNot(p2.uploadPath));
      expect(await File(p1.uploadPath).readAsBytes(), utf8.encode('photo-one'));
      expect(await File(p2.uploadPath).readAsBytes(), utf8.encode('photo-two'));
    });

    test('T11：applyRemoteInspectionSnapshot 拒绝晚到旧版本回滚并保护本地草稿', () async {
      final db = await FieldAppDatabase.openInMemory();
      addTearDown(db.close);

      await db.upsertInspection(const InspectionEntity(
        inspectionId: 'ORD-T11',
        stationId: 'WF-GANSU-01',
        turbineId: 'T1',
        baseVersion: 2,
        fields: {'notes': 'newer'},
        serverBaselineFields: {'notes': 'newer'},
        syncStatus: 'SYNCED',
        updatedAt: 20,
      ));

      final stale =
          await db.applyRemoteInspectionSnapshot(const InspectionEntity(
        inspectionId: 'ORD-T11',
        stationId: 'WF-GANSU-01',
        turbineId: 'T1',
        baseVersion: 1,
        fields: {'notes': 'older'},
        serverBaselineFields: {'notes': 'older'},
        syncStatus: 'SYNCED',
        updatedAt: 10,
      ));
      expect(stale.applied, isFalse);
      expect((await db.getInspection('ORD-T11'))!.baseVersion, 2);

      // 本地 PENDING 草稿不得被远端覆盖，并返回 skippedDueToLocalDraft=true
      await db.upsertInspection(const InspectionEntity(
        inspectionId: 'ORD-T08',
        stationId: 'WF-GANSU-01',
        turbineId: 'T1',
        baseVersion: 1,
        fields: {'notes': 'local'},
        serverBaselineFields: {'notes': 'A'},
        syncStatus: 'PENDING',
        updatedAt: 15,
      ));
      final skipped =
          await db.applyRemoteInspectionSnapshot(const InspectionEntity(
        inspectionId: 'ORD-T08',
        stationId: 'WF-GANSU-01',
        turbineId: 'T1',
        baseVersion: 2,
        fields: {'notes': 'remote'},
        serverBaselineFields: {'notes': 'remote'},
        syncStatus: 'SYNCED',
        updatedAt: 25,
      ));
      expect(skipped.skippedDueToLocalDraft, isTrue);
      expect((await db.getInspection('ORD-T08'))!.fields['notes'], 'local');
    });

    test('T13：独立上传域 uploadDio 遇到过期会话必须向业务 API 域续期', () async {
      final hits = <String>[];
      final fresh = _userSession('uploader');
      Future<String> startMock(String name) async {
        final s = await HttpServer.bind(InternetAddress.loopbackIPv4, 0);
        addTearDown(() => s.close(force: true));
        s.listen((req) async {
          await req.drain<void>();
          hits.add('$name${req.uri.path}');
          req.response.headers.contentType = ContentType.json;
          if (name == 'api' && req.uri.path == '/v1/auth/refresh') {
            req.response.write(jsonEncode(fresh.toJson()));
          } else if (name == 'media' && req.uri.path == '/v1/media/init') {
            req.response.statusCode =
                req.headers.value(HttpHeaders.authorizationHeader) ==
                        'Bearer ${fresh.accessToken}'
                    ? 200
                    : 401;
            req.response.write('{}');
          } else {
            req.response.statusCode = 404;
            req.response.write('{}');
          }
          await req.response.close();
        });
        return 'http://127.0.0.1:${s.port}';
      }

      final apiUrl = await startMock('api');
      final uploadUrl = await startMock('media');
      final auth = AuthSessionManager(store: InMemorySecureStore());
      await auth.setSession(_userSession('uploader', expiresAtMs: 0));
      final kit = await ResilientNetworkKit.initialize(
        ResilientNetworkConfig(
          cloudBaseUrl: apiUrl,
          uploadBaseUrl: uploadUrl,
          stationId: 'WF-GANSU-01',
          zstdDictAsset: null,
          enableNativeHttpAdapter: false,
          enableWebSocket: false,
          autoStartBackground: false,
          overrideDb: await FieldAppDatabase.openInMemory(),
          overrideAuthManager: auth,
        ),
      );
      addTearDown(kit.dispose);

      final resp =
          await kit.uploadDio.post<dynamic>('/v1/media/init', data: {});
      expect(resp.statusCode, 200);
      expect(hits.first, 'api/v1/auth/refresh');
    });

    test('T14：边缘路由连续故障达到阈值自动重探并回落云端', () async {
      var edgeHealthy = true;
      final router = EdgeCloudRouter(
        cloudBaseUrl: 'https://cloud.example',
        edgeBaseUrl: 'https://edge.local',
        prober: (url, _) async {
          if (url.contains('edge')) {
            return (ok: edgeHealthy, stationId: 'WF-GANSU-01', rttMs: 5);
          }
          return (ok: true, stationId: null, rttMs: 30);
        },
      );
      addTearDown(router.dispose);

      expect((await router.probeAndSelect()).mode, RouteMode.edgeLan);
      edgeHealthy = false;
      expect((await router.recordActiveRouteFailure(threshold: 2)).mode,
          RouteMode.edgeLan);
      expect((await router.recordActiveRouteFailure(threshold: 2)).mode,
          RouteMode.cloud);
    });

    test('T16：诊断遥测上报超时不得产生未捕获 Zone 异常且保留待重传记录', () async {
      final db = await FieldAppDatabase.openInMemory();
      final quality = NetworkQualityEngine()
        ..setManualOverride(NetworkTier.l3Good);
      final dio = Dio();
      dio.interceptors.add(InterceptorsWrapper(
        onRequest: (opt, h) => h.reject(DioException(
          requestOptions: opt,
          type: DioExceptionType.receiveTimeout,
        )),
      ));
      final telemetry = TelemetryCollector(db: db, deviceId: 'dev-1');
      addTearDown(() async {
        telemetry.dispose();
        dio.close(force: true);
        quality.dispose();
        await db.close();
      });

      await telemetry.record(
        stationId: 'WF-GANSU-01',
        endpoint: '/v1/work',
        protocol: 'http',
        channel: 'cloud',
        networkTier: 'L3',
        totalMs: 12,
        success: true,
      );

      final uncaught = <Object>[];
      final done = Completer<void>();
      runZonedGuarded(() async {
        final flushed = await telemetry.flushIfGoodNetwork(
          dio: dio,
          qualityEngine: quality,
        );
        expect(flushed, 0);
        done.complete();
      }, (e, _) => uncaught.add(e));
      await done.future;
      expect(uncaught, isEmpty);
      expect(await db.fetchTelemetryBatch(limit: 10), isNotEmpty);
    });

    test('T18：前台上传与 resumeAllIncomplete 重叠唤醒时共享同一在途上传，每片仅发一次 PUT', () async {
      final db = await FieldAppDatabase.openInMemory();
      final quality = NetworkQualityEngine()
        ..setManualOverride(NetworkTier.l2Weak);
      final scheduler = NetworkQoSScheduler(quality);
      var puts = 0;
      final firstPutBlocked = Completer<void>();
      final releasePut = Completer<void>();

      final server = await HttpServer.bind(InternetAddress.loopbackIPv4, 0);
      addTearDown(() async {
        await server.close(force: true);
        scheduler.dispose();
        quality.dispose();
        await db.close();
      });
      server.listen((req) async {
        await req.drain<void>();
        req.response.headers.contentType = ContentType.json;
        if (req.uri.path == '/v1/media/init') {
          req.response.write(jsonEncode({
            'instant_hit': false,
            'upload_id': 'u-1',
            'chunk_size': 65536,
            'total_chunks': 1,
            'uploaded_chunks': <int>[],
          }));
        } else if (req.method == 'PUT') {
          puts++;
          if (!firstPutBlocked.isCompleted) firstPutBlocked.complete();
          await releasePut.future;
          req.response.write(jsonEncode({'ok': true}));
        } else if (req.uri.path.endsWith('/complete')) {
          req.response.write(jsonEncode({'file_url': '/v1/media/blobs/test'}));
        }
        await req.response.close();
      });

      final dio = Dio(BaseOptions(baseUrl: 'http://127.0.0.1:${server.port}'));
      addTearDown(() => dio.close(force: true));
      final uploader = ChunkedResumableUploader(
        db: db,
        uploadDio: dio,
        uploadBaseUrl: 'http://127.0.0.1:${server.port}',
        qualityEngine: quality,
        scheduler: scheduler,
      );

      final tmp = await Directory.systemTemp.createTemp('sdk-t18-');
      addTearDown(() => tmp.delete(recursive: true));
      final file = await File('${tmp.path}/part.bin')
          .writeAsBytes(List.generate(4096, (i) => i % 251));

      final fg = uploader.uploadFile(file);
      await firstPutBlocked.future.timeout(const Duration(seconds: 4));
      final bg = uploader.resumeAllIncomplete();
      await Future<void>.delayed(const Duration(milliseconds: 120));
      releasePut.complete();

      await fg;
      await bg;
      expect(puts, 1);
    });
  });
}
