import 'dart:async';
import 'dart:io';
import 'http_dns_resolver.dart';

/// RFC 8305 Happy Eyeballs v2 双栈 250ms 错峰竞速连接器
///
/// 解决偏远基站典型故障：运营商分配了无外网路由的假 IPv6 地址，导致标准 Socket.connect 死等 15~20s。
/// 算法：
/// 1. 交替排列首选地址族与备用地址族（IPv4/IPv6）；
/// 2. 每隔 250ms 错峰发起一个竞速建连，谁最先建连成功立刻采用并取消其余待决连接；
/// 3. 将胜出地址族回写到 HttpDnsResolver 缓存，下次直接首发最优协议族。
class HappyEyeballsConnector {
  final HttpDnsResolver _dnsResolver;
  final Duration staggerDelay;

  HappyEyeballsConnector({
    required HttpDnsResolver dnsResolver,
    this.staggerDelay = const Duration(milliseconds: 250),
  }) : _dnsResolver = dnsResolver;

  Future<Socket> connect(
    String host,
    int port, {
    Duration timeout = const Duration(seconds: 8),
  }) async {
    final deadline = DateTime.now().add(timeout);
    Duration remaining() {
      final left = deadline.difference(DateTime.now());
      return left.isNegative ? Duration.zero : left;
    }

    final dnsBudget = remaining();
    if (dnsBudget == Duration.zero) {
      throw TimeoutException(
          'Connect deadline exceeded before DNS for $host:$port', timeout);
    }
    final ips = await _dnsResolver.resolve(host, timeout: dnsBudget);
    final connectBudget = remaining();
    if (connectBudget == Duration.zero) {
      throw TimeoutException(
          'Connect deadline exceeded after DNS for $host:$port', timeout);
    }
    if (ips.isEmpty) {
      return Socket.connect(host, port, timeout: connectBudget);
    }

    final preferred = await _dnsResolver.getPreferredFamily(host);
    final ordered = _interleaveByFamily(ips, preferred);
    if (ordered.length == 1) {
      return Socket.connect(ordered.first, port, timeout: remaining());
    }

    final winner = Completer<Socket>();
    final errors = <Object>[];
    final timers = <Timer>[];
    var finished = 0;
    var cancelled = false;

    void cancelPendingTimers() {
      cancelled = true;
      for (final t in timers) {
        t.cancel();
      }
      timers.clear();
    }

    void tryIp(String ip) {
      if (cancelled || winner.isCompleted) return;
      final left = remaining();
      if (left == Duration.zero) {
        finished++;
        if (finished >= ordered.length && !winner.isCompleted) {
          cancelPendingTimers();
          winner.completeError(
            TimeoutException(
                'HappyEyeballs timed out for $host:$port', timeout),
          );
        }
        return;
      }
      Socket.connect(ip, port, timeout: left).then(
        (socket) {
          if (!cancelled && !winner.isCompleted) {
            cancelPendingTimers();
            winner.complete(socket);
            final addr = InternetAddress.tryParse(ip);
            if (addr != null) {
              final family =
                  addr.type == InternetAddressType.IPv6 ? 'ipv6' : 'ipv4';
              unawaited(_dnsResolver.recordPreferredFamily(host, family));
            }
          } else {
            socket.destroy();
          }
        },
        onError: (Object err) {
          errors.add(err);
          finished++;
          if (finished >= ordered.length && !winner.isCompleted) {
            cancelPendingTimers();
            winner.completeError(
              SocketException(
                  'HappyEyeballs failed for $host:$port (${errors.last})'),
            );
          }
        },
      );
    }

    // 250ms 错峰发车竞速，统一受全局 deadline 约束并在胜出或超时后立即撤销所有未发定时器
    for (var i = 0; i < ordered.length; i++) {
      if (i == 0) {
        tryIp(ordered[i]);
      } else {
        timers.add(Timer(staggerDelay * i, () => tryIp(ordered[i])));
      }
    }

    try {
      return await winner.future.timeout(remaining());
    } catch (_) {
      cancelPendingTimers();
      rethrow;
    }
  }

  static List<String> _interleaveByFamily(
      List<String> ips, String preferredFamily) {
    final v4 = <String>[];
    final v6 = <String>[];
    for (final ip in ips) {
      final parsed = InternetAddress.tryParse(ip);
      if (parsed == null) continue;
      if (parsed.type == InternetAddressType.IPv6) {
        v6.add(ip);
      } else {
        v4.add(ip);
      }
    }

    // 默认优先 IPv4，若历史记忆 IPv6 胜出则优先 IPv6，然后严格交叉排列
    final primary = preferredFamily == 'ipv6' ? v6 : v4;
    final secondary = preferredFamily == 'ipv6' ? v4 : v6;

    final result = <String>[];
    final maxLen =
        primary.length > secondary.length ? primary.length : secondary.length;
    for (var i = 0; i < maxLen; i++) {
      if (i < primary.length) result.add(primary[i]);
      if (i < secondary.length) result.add(secondary[i]);
    }
    return result;
  }
}
