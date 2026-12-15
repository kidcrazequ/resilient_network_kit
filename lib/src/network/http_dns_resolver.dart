import 'dart:async';
import 'dart:convert';
import 'dart:io';
import '../storage/app_database.dart';

typedef DohFetcher = Future<List<String>> Function(String host);

/// HttpDNS / DoH 解析器 + SQLite 持久化 Stale-IP 容忍 + 内置保底 IP 池
///
/// 解决弱网痛点：
/// 1. 避免 UDP 53 端口 DNS 查询丢包动辄白等 5 秒超时；
/// 2. 弱网时允许先用略过 TTL 的缓存 IP 直连（TLS SNI 与 HTTP Host 头仍保持原域名），后台异步刷新；
/// 3. 首次冷启动无缓存且 DNS 失败时，降级至内置可信 IP 兜底池。
class HttpDnsResolver {
  final FieldAppDatabase _db;
  final Map<String, List<String>> _builtinFallbackPool;
  final Duration defaultTtl;
  final DohFetcher? _customDohFetcher;

  final Map<String, DnsCacheEntry> _memCache = {};

  HttpDnsResolver({
    required FieldAppDatabase db,
    Map<String, List<String>>? builtinFallbackPool,
    this.defaultTtl = const Duration(minutes: 10),
    DohFetcher? customDohFetcher,
  })  : _db = db,
        _builtinFallbackPool = builtinFallbackPool ?? const {},
        _customDohFetcher = customDohFetcher;

  /// 解析主机 IP 列表：优先内存/磁盘缓存（允许 Stale-While-Revalidate），其次 DoH/系统 DNS，最后内置池
  Future<List<String>> resolve(
    String host, {
    bool allowStale = true,
    Duration timeout = const Duration(seconds: 3),
  }) async {
    // 已经是 IP 字面量直接返回
    if (InternetAddress.tryParse(host) != null) {
      return [host];
    }

    final nowMs = DateTime.now().millisecondsSinceEpoch;
    final cached = _memCache[host] ?? await _db.getDnsCache(host);
    if (cached != null && cached.ips.isNotEmpty) {
      _memCache[host] = cached;
      if (!cached.isExpired(nowMs)) {
        return cached.ips;
      }
      if (allowStale) {
        // 弱网 Stale-While-Revalidate：立刻返回过期缓存 IP，后台静默刷新
        unawaited(_refreshInBackground(host));
        return cached.ips;
      }
    }

    final fresh = await _fetchFresh(host, timeout: timeout);
    if (fresh.isNotEmpty) {
      return fresh;
    }

    // 若联网刷新失败但有旧缓存，优先旧缓存，否则退到内置兜底 IP 池
    if (cached != null && cached.ips.isNotEmpty) {
      return cached.ips;
    }
    return _builtinFallbackPool[host] ?? const [];
  }

  /// 联网或冷启动预解析核心业务域名
  Future<void> preResolveAll(List<String> hosts) async {
    await Future.wait(hosts.map(_refreshInBackground));
  }

  Future<void> _refreshInBackground(String host) async {
    try {
      await _fetchFresh(host);
    } catch (_) {
      // 弱网后台刷新失败静默忽略，保留 Stale IP
    }
  }

  Future<List<String>> _fetchFresh(
    String host, {
    Duration timeout = const Duration(seconds: 3),
  }) async {
    final ips = <String>[];
    final seen = <String>{};
    void addAllUnique(Iterable<String> list) {
      for (final ip in list) {
        if (InternetAddress.tryParse(ip) != null && seen.add(ip)) {
          ips.add(ip);
        }
      }
    }

    // 1. 优先尝试 DoH / HttpDNS（并发查 A 与 AAAA 双栈，统一受 timeout 约束）
    try {
      final dohIps = _customDohFetcher != null
          ? await _customDohFetcher(host).timeout(timeout)
          : await _defaultDohQuery(host, timeout: timeout);
      addAllUnique(dohIps);
    } catch (_) {}

    // 2. DoH 未返回完整结果或不可达时回退系统 DNS（覆盖 IPv4/IPv6）
    if (ips.isEmpty) {
      try {
        final addrs = await InternetAddress.lookup(host).timeout(timeout);
        addAllUnique(addrs.map((a) => a.address));
      } catch (_) {}
    }

    if (ips.isNotEmpty) {
      final nowMs = DateTime.now().millisecondsSinceEpoch;
      final existing = _memCache[host] ?? await _db.getDnsCache(host);
      final entry = DnsCacheEntry(
        host: host,
        ips: ips,
        preferredFamily: existing?.preferredFamily ?? 'auto',
        ttlExpireAt: nowMs + defaultTtl.inMilliseconds,
        updatedAt: nowMs,
      );
      _memCache[host] = entry;
      await _db.saveDnsCache(entry);
    }
    return ips;
  }

  Future<void> recordPreferredFamily(String host, String family) async {
    final existing = _memCache[host] ?? await _db.getDnsCache(host);
    if (existing == null) return;
    final updated = DnsCacheEntry(
      host: host,
      ips: existing.ips,
      preferredFamily: family,
      ttlExpireAt: existing.ttlExpireAt,
      updatedAt: DateTime.now().millisecondsSinceEpoch,
    );
    _memCache[host] = updated;
    await _db.saveDnsCache(updated);
  }

  Future<String> getPreferredFamily(String host) async {
    final existing = _memCache[host] ?? await _db.getDnsCache(host);
    return existing?.preferredFamily ?? 'auto';
  }

  Future<List<String>> _defaultDohQuery(
    String host, {
    Duration timeout = const Duration(seconds: 3),
  }) async {
    final results = await Future.wait([
      _queryDohType(host, 'A', timeout),
      _queryDohType(host, 'AAAA', timeout),
    ]);
    return [...results[0], ...results[1]];
  }

  Future<List<String>> _queryDohType(
    String host,
    String recordType,
    Duration timeout,
  ) async {
    final client = HttpClient()..connectionTimeout = timeout;
    try {
      final uri = Uri.https(
          'dns.alidns.com', '/resolve', {'name': host, 'type': recordType});
      final req = await client.getUrl(uri).timeout(timeout);
      req.headers.set('Accept', 'application/dns-json');
      final resp = await req.close().timeout(timeout);
      if (resp.statusCode != 200) return const [];
      final text = await resp.transform(utf8.decoder).join().timeout(timeout);
      final decoded = jsonDecode(text) as Map<String, dynamic>;
      final answers = (decoded['Answer'] as List<dynamic>?) ?? const [];
      return answers
          .whereType<Map<String, dynamic>>()
          .where((a) => a['type'] == 1 || a['type'] == 28)
          .map((a) => a['data'].toString())
          .where((ip) => InternetAddress.tryParse(ip) != null)
          .toList();
    } catch (_) {
      return const [];
    } finally {
      client.close(force: true);
    }
  }
}
