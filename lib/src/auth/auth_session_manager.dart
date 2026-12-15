import 'dart:async';
import 'dart:convert';
import 'dart:io';
import 'dart:math';
import 'package:dio/dio.dart';
import 'package:flutter/services.dart';
import 'package:flutter_secure_storage/flutter_secure_storage.dart';

/// 抽象系统安全键值存储（生产走 iOS Keychain / Android Keystore，单测可注入内存实现）
abstract class SecureKeyValueStore {
  Future<String?> read(String key);
  Future<void> write(String key, String value);
  Future<void> delete(String key);
}

class PlatformSecureStore implements SecureKeyValueStore {
  final FlutterSecureStorage _storage;
  final Map<String, String> _macFallback = {};

  PlatformSecureStore([FlutterSecureStorage? storage])
      : _storage = storage ??
            const FlutterSecureStorage(
              aOptions: AndroidOptions(encryptedSharedPreferences: true),
              iOptions: IOSOptions(
                accessibility: KeychainAccessibility.first_unlock_this_device,
              ),
              mOptions: MacOsOptions(
                useDataProtectionKeyChain: false,
              ),
            );

  @override
  Future<String?> read(String key) async {
    try {
      return await _storage.read(key: key);
    } on PlatformException {
      if (Platform.isMacOS) return _macFallback[key];
      rethrow;
    }
  }

  @override
  Future<void> write(String key, String value) async {
    try {
      await _storage.write(key: key, value: value);
    } on PlatformException {
      if (Platform.isMacOS) {
        _macFallback[key] = value;
        return;
      }
      rethrow;
    }
  }

  @override
  Future<void> delete(String key) async {
    try {
      await _storage.delete(key: key);
    } on PlatformException {
      if (Platform.isMacOS) {
        _macFallback.remove(key);
        return;
      }
      rethrow;
    }
  }
}

class InMemorySecureStore implements SecureKeyValueStore {
  final Map<String, String> _data = {};

  @override
  Future<String?> read(String key) async => _data[key];

  @override
  Future<void> write(String key, String value) async => _data[key] = value;

  @override
  Future<void> delete(String key) async => _data.remove(key);
}

class AuthSession {
  final String userId;
  final String displayName;
  final List<String> allowedStationIds; // 场站级 RBAC 授权列表
  final String accessToken;
  final String refreshToken;
  final int accessExpiresAtMs;
  final int offlineGraceUntilMs; // 场站离线宽限期（如 7 天内进山无网仍允许操作本地库）

  const AuthSession({
    required this.userId,
    required this.displayName,
    required this.allowedStationIds,
    required this.accessToken,
    required this.refreshToken,
    required this.accessExpiresAtMs,
    required this.offlineGraceUntilMs,
  });

  bool isAccessExpired({int skewMs = 30000}) =>
      DateTime.now().millisecondsSinceEpoch + skewMs >= accessExpiresAtMs;

  bool get isWithinOfflineGrace =>
      DateTime.now().millisecondsSinceEpoch < offlineGraceUntilMs;

  bool canAccessStation(String stationId) =>
      allowedStationIds.contains('*') || allowedStationIds.contains(stationId);

  Map<String, dynamic> toJson() => {
        'user_id': userId,
        'display_name': displayName,
        'allowed_station_ids': allowedStationIds,
        'access_token': accessToken,
        'refresh_token': refreshToken,
        'access_expires_at_ms': accessExpiresAtMs,
        'offline_grace_until_ms': offlineGraceUntilMs,
      };

  factory AuthSession.fromJson(Map<String, dynamic> m) => AuthSession(
        userId: m['user_id'] as String,
        displayName: (m['display_name'] ?? m['user_id']).toString(),
        allowedStationIds:
            ((m['allowed_station_ids'] as List<dynamic>?) ?? const [])
                .map((e) => e.toString())
                .toList(),
        accessToken: m['access_token'] as String,
        refreshToken: m['refresh_token'] as String,
        accessExpiresAtMs: (m['access_expires_at_ms'] as num).toInt(),
        offlineGraceUntilMs: (m['offline_grace_until_ms'] as num).toInt(),
      );
}

typedef TokenRefresher = Future<AuthSession> Function(String refreshToken);
typedef LoginInvoker = Future<AuthSession> Function(
    String username, String password);

/// 生产级认证会话与密钥管理器
///
/// 职责：
/// 1. 托管 SQLCipher 256-bit 随机 AES 加密密钥（首次生成存入系统 Keychain/Keystore）；
/// 2. 持久化 JWT AccessToken + RefreshToken 与场站 RBAC 权限列表；
/// 3. 401 并发无感续期（SingleFlight）：10 个在途请求同时收到 401 只发 1 次 refresh 请求；
/// 4. 支持风电场站离线宽限期：进无信号盲区只要离线会话未超 7 天宽限，照常读写本地加密库。
class AuthSessionManager {
  static const _kSessionKey = 'field_auth_session_v1';
  static const _kDbPassphraseKey = 'field_sqlcipher_key_v1';
  static const _kDeviceIdKey = 'field_device_id_v1';

  final SecureKeyValueStore _store;
  final TokenRefresher? _tokenRefresher;
  final LoginInvoker? _loginInvoker;

  final StreamController<AuthSession?> _controller =
      StreamController<AuthSession?>.broadcast();
  AuthSession? _session;
  int _sessionEpoch = 0;
  Future<AuthSession?>? _inFlightRefresh;
  Future<void> _persistChain = Future<void>.value();

  AuthSessionManager({
    SecureKeyValueStore? store,
    TokenRefresher? tokenRefresher,
    LoginInvoker? loginInvoker,
  })  : _store = store ?? PlatformSecureStore(),
        _tokenRefresher = tokenRefresher,
        _loginInvoker = loginInvoker;

  AuthSession? get currentSession => _session;
  Stream<AuthSession?> get stream => _controller.stream;
  bool get isAuthenticated =>
      _session != null && _session!.isWithinOfflineGrace;

  String get currentUserId => _session?.userId ?? 'anonymous';

  Future<void> loadFromSecureStore() async {
    final raw = await _store.read(_kSessionKey);
    if (raw == null || raw.isEmpty) return;
    try {
      _session = AuthSession.fromJson(jsonDecode(raw) as Map<String, dynamic>);
      _emit();
    } catch (_) {
      await _store.delete(_kSessionKey);
    }
  }

  /// 获取或生成 256-bit 高熵 SQLCipher 数据库加密密钥（托管于 Keychain / Keystore）
  Future<String> getOrCreateDatabaseKey() async {
    final existing = await _store.read(_kDbPassphraseKey);
    if (existing != null && existing.length >= 64) {
      return existing;
    }
    final rng = Random.secure();
    final bytes = List<int>.generate(32, (_) => rng.nextInt(256));
    final hexKey = bytes.map((b) => b.toRadixString(16).padLeft(2, '0')).join();
    await _store.write(_kDbPassphraseKey, hexKey);
    return hexKey;
  }

  /// 获取或生成持久化设备标识（替代硬编码 deviceId）
  Future<String> getOrCreateDeviceId() async {
    final existing = await _store.read(_kDeviceIdKey);
    if (existing != null && existing.isNotEmpty) return existing;
    final rng = Random.secure();
    final suffix = List<int>.generate(8, (_) => rng.nextInt(256))
        .map((b) => b.toRadixString(16).padLeft(2, '0'))
        .join();
    final id = 'field-dev-$suffix';
    await _store.write(_kDeviceIdKey, id);
    return id;
  }

  Future<AuthSession> login({
    required String username,
    required String password,
    required Dio authDio,
    required String baseUrl,
  }) async {
    final session = _loginInvoker != null
        ? await _loginInvoker(username, password)
        : await _defaultHttpLogin(authDio, baseUrl, username, password);
    await setSession(session);
    return session;
  }

  Future<void> _enqueuePersist(Future<void> Function() action) {
    final next = _persistChain.then((_) => action());
    _persistChain = next.catchError((_) {});
    return next;
  }

  Future<void> setSession(AuthSession session) async {
    _sessionEpoch++;
    _inFlightRefresh = null;
    _session = session;
    final encoded = jsonEncode(session.toJson());
    await _enqueuePersist(() => _store.write(_kSessionKey, encoded));
    _emit();
  }

  Future<void> logout() async {
    _sessionEpoch++;
    _inFlightRefresh = null;
    _session = null;
    await _enqueuePersist(() => _store.delete(_kSessionKey));
    _emit();
  }

  /// 校验当前登录账号是否有权访问指定场站（客户端前置防越权，服务端同样强制校验）
  void assertStationAuthorized(String stationId) {
    final s = _session;
    if (s == null || !s.canAccessStation(stationId)) {
      throw StateError(
          'RBAC denied: operator ${s?.userId ?? "none"} cannot access $stationId');
    }
  }

  /// 获取可用 AccessToken；若临近过期且有网，通过 SingleFlight 合并并发续期
  /// 严格校验会话代次与用户身份，登出或切账号后绝不返回旧用户的过期凭据。
  Future<String?> getValidAccessToken({
    Dio? authDio,
    String? baseUrl,
    bool forceRefresh = false,
  }) async {
    final s = _session;
    if (s == null) return null;
    if (!forceRefresh && !s.isAccessExpired()) {
      return s.accessToken;
    }
    final startEpoch = _sessionEpoch;
    final startUserId = s.userId;
    final refreshed =
        await refreshTokenSingleFlight(authDio: authDio, baseUrl: baseUrl);
    if (_sessionEpoch != startEpoch ||
        _session == null ||
        _session!.userId != startUserId) {
      return null;
    }
    return refreshed?.accessToken ?? s.accessToken;
  }

  /// SingleFlight 并发去重续期：多个请求同时遇 401 仅发起 1 次 /v1/auth/refresh
  /// 使用 _sessionEpoch 代次校验，防止晚到的刷新结果撤销用户已执行的登出或账号切换。
  Future<AuthSession?> refreshTokenSingleFlight({
    Dio? authDio,
    String? baseUrl,
  }) async {
    final s = _session;
    if (s == null) return null;
    if (_inFlightRefresh != null) {
      return _inFlightRefresh;
    }

    final startEpoch = _sessionEpoch;
    final expectedUserId = s.userId;
    final completer = Completer<AuthSession?>();
    final future = completer.future;
    _inFlightRefresh = future;

    () async {
      try {
        AuthSession next;
        if (_tokenRefresher != null) {
          next = await _tokenRefresher(s.refreshToken);
        } else if (authDio != null && baseUrl != null) {
          final resp = await authDio.post<Map<String, dynamic>>(
            '$baseUrl/v1/auth/refresh',
            data: {'refresh_token': s.refreshToken},
          );
          next = AuthSession.fromJson(resp.data!);
        } else {
          completer.complete(null);
          return;
        }
        // 代次或用户已变更（例如续期期间用户已退出登录或切换账号），丢弃过期的刷新结果
        if (_sessionEpoch != startEpoch ||
            _session == null ||
            _session!.userId != expectedUserId) {
          completer.complete(null);
          return;
        }
        _session = next;
        final encoded = jsonEncode(next.toJson());
        await _enqueuePersist(() async {
          if (_sessionEpoch == startEpoch &&
              _session?.userId == expectedUserId) {
            await _store.write(_kSessionKey, encoded);
          }
        });
        if (_sessionEpoch != startEpoch) {
          completer.complete(null);
          return;
        }
        _emit();
        completer.complete(next);
      } catch (_) {
        completer.complete(null);
      } finally {
        if (identical(_inFlightRefresh, future)) {
          _inFlightRefresh = null;
        }
      }
    }();

    return future;
  }

  Future<AuthSession> _defaultHttpLogin(
    Dio authDio,
    String baseUrl,
    String username,
    String password,
  ) async {
    final resp = await authDio.post<Map<String, dynamic>>(
      '$baseUrl/v1/auth/login',
      data: {'username': username, 'password': password},
    );
    return AuthSession.fromJson(resp.data!);
  }

  void _emit() {
    if (!_controller.isClosed) _controller.add(_session);
  }

  void dispose() {
    _controller.close();
  }
}
