import 'dart:async';
import 'dart:convert';
import 'dart:io';
import 'dart:typed_data';
import 'package:dio/dio.dart';
import 'package:native_dio_adapter/native_dio_adapter.dart';

import '../auth/auth_session_manager.dart';
import '../protocol/zstd_dict_codec.dart';
import 'network_quality_engine.dart';
import 'telemetry_collector.dart';

/// 现代原生 HTTP/3 (QUIC) + 连接迁移 + 动态超时 + Zstd 静态字典压缩 + 全链路遥测 Dio 工厂
///
/// - Android：启用 Cronet（HTTP/3 QUIC、quicHints 省 Alt-Svc RTT、HTTP/2、Brotli）
/// - iOS / macOS：启用 NSURLSession（HTTP/3 QUIC、Connection Migration、低数据模式放行关键业务）
/// - UDP 443 被场站防火墙拦截时，Cronet / NSURLSession 自动静默降级至 HTTP/2 + TLS 1.3
class NativeHttpClientFactory {
  NativeHttpClientFactory._();

  static Dio create({
    required String baseUrl,
    String? authBaseUrl,
    required NetworkQualityEngine qualityEngine,
    required ZstdDictCodec zstdCodec,
    required TelemetryCollector telemetry,
    AuthSessionManager? authManager,
    String stationId = 'WF-GANSU-01',
    List<String> quicHintHosts = const [],
    bool enableNativeAdapter = true,
  }) {
    final dio = Dio(
      BaseOptions(
        baseUrl: baseUrl,
        // connectTimeout / receiveTimeout 留空，统一由 _DynamicTimeoutAndZstdInterceptor 按 L0~L3 分档动态注入，
        // 若调用方在单次 Options 中显式传入则会保留调用方覆盖值。
        sendTimeout: const Duration(seconds: 12),
        responseType: ResponseType.bytes, // 统一收原始字节，便于无缝解压 Zstd 静态字典或 Protobuf
        headers: {
          'Accept-Encoding': zstdCodec.acceptEncodingHeader,
          if (zstdCodec.hasNativeZstd) 'X-Dict-Id': zstdCodec.dictId,
        },
      ),
    );

    if (enableNativeAdapter) {
      _attachNativeAdapter(dio, baseUrl: baseUrl, quicHintHosts: quicHintHosts);
    }

    // 0. JWT 认证注入 + 401 SingleFlight 并发无感续期拦截器
    // 独立上传域（uploadBaseUrl）不承载 /v1/auth/refresh，必须定向至核心 API 域 authBaseUrl
    if (authManager != null) {
      final effectiveAuthBaseUrl =
          (authBaseUrl != null && authBaseUrl.isNotEmpty)
              ? authBaseUrl
              : baseUrl;
      final refreshDio = Dio(BaseOptions(
        baseUrl: effectiveAuthBaseUrl,
        connectTimeout: const Duration(seconds: 6),
        receiveTimeout: const Duration(seconds: 10),
      ));
      dio.interceptors.add(_AuthRefreshInterceptor(
        authManager: authManager,
        baseUrl: effectiveAuthBaseUrl,
        retryDio: dio,
        refreshDio: refreshDio,
      ));
    }

    // 1. 动态超时拦截器（按 L0~L3 实时调整，不再固定 30s 死等）
    dio.interceptors.add(_DynamicTimeoutAndZstdInterceptor(
      qualityEngine: qualityEngine,
      zstdCodec: zstdCodec,
    ));

    // 2. 全链路遥测与网络质量被动采样拦截器
    dio.interceptors.add(_TelemetryAndQualityInterceptor(
      qualityEngine: qualityEngine,
      telemetry: telemetry,
      stationId: stationId,
    ));

    return dio;
  }

  static void _attachNativeAdapter(
    Dio dio, {
    required String baseUrl,
    required List<String> quicHintHosts,
  }) {
    try {
      if (Platform.isAndroid) {
        final uri = Uri.tryParse(baseUrl);
        final hints = <(String, int, int)>[
          if (uri != null && uri.host.isNotEmpty)
            (uri.host, uri.hasPort ? uri.port : 443, 443),
          for (final h in quicHintHosts) (h, 443, 443),
        ];
        final engine = CronetEngine.build(
          cacheMode: CacheMode.memory,
          cacheMaxSize: 10 * 1024 * 1024,
          enableQuic: true,
          enableHttp2: true,
          enableBrotli: true,
          quicHints: hints,
          useBuiltInDnsResolver: true,
          enableStaleDns: true,
        );
        dio.httpClientAdapter = NativeAdapter(createCronetEngine: () => engine);
      } else if (Platform.isIOS || Platform.isMacOS) {
        final config = URLSessionConfiguration.defaultSessionConfiguration()
          ..waitsForConnectivity = false
          ..allowsExpensiveNetworkAccess = true
          ..allowsConstrainedNetworkAccess = true;
        dio.httpClientAdapter =
            NativeAdapter(createCupertinoConfiguration: () => config);
      }
    } catch (_) {
      // 单元测试或无原生通道环境自动保留 Dio 默认适配器
    }
  }
}

class _DynamicTimeoutAndZstdInterceptor extends Interceptor {
  final NetworkQualityEngine qualityEngine;
  final ZstdDictCodec zstdCodec;

  _DynamicTimeoutAndZstdInterceptor({
    required this.qualityEngine,
    required this.zstdCodec,
  });

  @override
  void onRequest(RequestOptions options, RequestInterceptorHandler handler) {
    final tier = qualityEngine.current.tier;
    // 按网络等级精细设定 connectTimeout 与 receiveTimeout
    switch (tier) {
      case NetworkTier.l3Good:
        options.connectTimeout ??= const Duration(seconds: 4);
        options.receiveTimeout ??= const Duration(seconds: 8);
      case NetworkTier.l2Weak:
        options.connectTimeout ??= const Duration(seconds: 8);
        options.receiveTimeout ??= const Duration(seconds: 15);
      case NetworkTier.l1ExtremeWeak:
        options.connectTimeout ??= const Duration(seconds: 12);
        options.receiveTimeout ??= const Duration(seconds: 20);
      case NetworkTier.l0Offline:
        options.connectTimeout ??= const Duration(seconds: 4);
        options.receiveTimeout ??= const Duration(seconds: 6);
    }

    // 若业务传入 Map/String 且允许压缩，自动上行 Zstd 静态字典或 Gzip 瘦身
    if (options.extra['disableRequestCompression'] != true &&
        options.data != null &&
        options.data is! Stream &&
        options.data is! FormData) {
      Uint8List? rawBytes;
      if (options.data is Uint8List) {
        rawBytes = options.data as Uint8List;
      } else if (options.data is Map || options.data is List) {
        rawBytes = Uint8List.fromList(utf8.encode(jsonEncode(options.data)));
        options.headers.putIfAbsent(
            'Content-Type', () => 'application/json; charset=utf-8');
      } else if (options.data is String) {
        rawBytes = Uint8List.fromList(utf8.encode(options.data as String));
      }

      if (rawBytes != null && rawBytes.length >= 64) {
        final compressed = zstdCodec.compress(rawBytes);
        if (compressed.contentEncoding != 'identity') {
          options.data = compressed.bytes;
          options.headers['Content-Encoding'] = compressed.contentEncoding;
          if (compressed.dictId != null) {
            options.headers['X-Dict-Id'] = compressed.dictId;
          }
        } else {
          options.data = rawBytes;
        }
        options.extra['_uploadBytes'] = (options.data as Uint8List).length;
      }
    }

    handler.next(options);
  }

  @override
  void onResponse(
      Response<dynamic> response, ResponseInterceptorHandler handler) {
    _decodeResponsePayload(response);
    handler.next(response);
  }

  @override
  void onError(DioException err, ErrorInterceptorHandler handler) {
    if (err.response != null) {
      try {
        _decodeResponsePayload(err.response!);
      } catch (_) {}
    }
    handler.next(err);
  }

  void _decodeResponsePayload(Response<dynamic> response) {
    final raw = response.data;
    if (raw is Uint8List || raw is List<int>) {
      final bytes =
          raw is Uint8List ? raw : Uint8List.fromList(raw as List<int>);
      final enc = response.headers.value('content-encoding');
      final dictId = response.headers.value('x-dict-id');
      final decodedBytes = (enc != null && enc.isNotEmpty)
          ? zstdCodec.decompress(bytes,
              contentEncoding: enc, responseDictId: dictId)
          : bytes;

      final ctype =
          (response.headers.value('content-type') ?? '').toLowerCase();
      if (ctype.contains('application/json') && decodedBytes.isNotEmpty) {
        response.data = jsonDecode(utf8.decode(decodedBytes));
      } else {
        response.data = decodedBytes;
      }
    }
  }
}

class _TelemetryAndQualityInterceptor extends Interceptor {
  final NetworkQualityEngine qualityEngine;
  final TelemetryCollector telemetry;
  final String stationId;

  _TelemetryAndQualityInterceptor({
    required this.qualityEngine,
    required this.telemetry,
    required this.stationId,
  });

  @override
  void onRequest(RequestOptions options, RequestInterceptorHandler handler) {
    options.extra['_startMs'] = DateTime.now().millisecondsSinceEpoch;
    handler.next(options);
  }

  @override
  void onResponse(
      Response<dynamic> response, ResponseInterceptorHandler handler) {
    final startMs = (response.requestOptions.extra['_startMs'] as int?) ??
        DateTime.now().millisecondsSinceEpoch;
    final elapsedMs =
        (DateTime.now().millisecondsSinceEpoch - startMs).clamp(1, 600000);
    final uploadBytes = response.requestOptions.extra['_uploadBytes'] as int?;

    qualityEngine.recordSample(
      success: true,
      rttMs: elapsedMs.toDouble(),
      uploadedBytes: uploadBytes,
      uploadDurationMs: elapsedMs,
    );

    final channel = response.headers.value('x-server-mode') ??
        (response.requestOptions.extra['channel'] as String?) ??
        'cloud';
    // 仅记录服务端或适配器明确标注的实际协商协议；Alt-Svc 仅表示未来升级建议，绝不臆测为当前请求协议
    final protocol = response.headers.value('x-protocol') ??
        (response.requestOptions.extra['negotiated_protocol'] as String?) ??
        'unknown';

    unawaited(telemetry.record(
      stationId: stationId,
      endpoint: response.requestOptions.path,
      protocol: protocol,
      channel: channel,
      networkTier: qualityEngine.current.tier.code,
      totalMs: elapsedMs,
      payloadBytes: uploadBytes ?? 0,
      success: true,
    ));

    handler.next(response);
  }

  @override
  void onError(DioException err, ErrorInterceptorHandler handler) {
    final startMs = (err.requestOptions.extra['_startMs'] as int?) ??
        DateTime.now().millisecondsSinceEpoch;
    final elapsedMs =
        (DateTime.now().millisecondsSinceEpoch - startMs).clamp(1, 600000);

    // 区分“真实传输层不可达/超时”与“服务端 429 限流 / 5xx 错误”：
    // 收到 429 或 5xx 说明链路本身可达，绝不能据此把整台设备误判为 L0 离线。
    final status = err.response?.statusCode;
    final isCancelled = err.type == DioExceptionType.cancel;
    final isTransportFailure =
        !isCancelled && (status == null || status == 408);
    final shouldRecordTelemetry = !isCancelled &&
        (isTransportFailure ||
            status == 429 ||
            (status != null && status >= 500));

    if (isTransportFailure) {
      qualityEngine.recordSample(success: false, rttMs: elapsedMs.toDouble());
    }
    if (shouldRecordTelemetry) {
      final errProtocol =
          err.response?.headers.value('x-protocol') ?? 'unknown';
      unawaited(telemetry.record(
        stationId: stationId,
        endpoint: err.requestOptions.path,
        protocol: errProtocol,
        channel: (err.requestOptions.extra['channel'] as String?) ?? 'cloud',
        networkTier: qualityEngine.current.tier.code,
        totalMs: elapsedMs,
        payloadBytes: 0,
        success: false,
        errorCode: status?.toString() ?? err.type.name,
      ));
    }

    handler.next(err);
  }
}

class _AuthRefreshInterceptor extends Interceptor {
  final AuthSessionManager authManager;
  final String baseUrl;
  final Dio retryDio;
  final Dio refreshDio;

  _AuthRefreshInterceptor({
    required this.authManager,
    required this.baseUrl,
    required this.retryDio,
    required this.refreshDio,
  });

  @override
  Future<void> onRequest(
      RequestOptions options, RequestInterceptorHandler handler) async {
    if (!options.path.contains('/v1/auth/')) {
      final token = await authManager.getValidAccessToken(
        authDio: refreshDio,
        baseUrl: baseUrl,
      );
      if (token != null && token.isNotEmpty) {
        options.headers['Authorization'] = 'Bearer $token';
      }
    }
    handler.next(options);
  }

  @override
  Future<void> onError(
      DioException err, ErrorInterceptorHandler handler) async {
    final status = err.response?.statusCode;
    final alreadyRetried = err.requestOptions.extra['_authRetried'] == true;
    if (status == 401 &&
        !alreadyRetried &&
        !err.requestOptions.path.contains('/v1/auth/')) {
      final refreshed = await authManager.refreshTokenSingleFlight(
        authDio: refreshDio,
        baseUrl: baseUrl,
      );
      if (refreshed != null) {
        final req = err.requestOptions;
        req.extra['_authRetried'] = true;
        req.headers['Authorization'] = 'Bearer ${refreshed.accessToken}';
        try {
          final response = await retryDio.fetch<dynamic>(req);
          handler.resolve(response);
          return;
        } catch (retryErr) {
          handler.next(retryErr is DioException ? retryErr : err);
          return;
        }
      }
    }
    handler.next(err);
  }
}
