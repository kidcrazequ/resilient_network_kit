import 'package:flutter_test/flutter_test.dart';

import 'package:resilient_network_kit/resilient_network_kit.dart';

void main() {
  group('媒体优化、动态分片、HttpDNS 与端边云路由单元测试', () {
    test('CdnImageUrlOptimizer 按 L0~L3 自动降级缩略图参数与自动下载策略', () {
      const opt = CdnImageUrlOptimizer();
      const raw = 'https://cdn.wind.cn/photos/blade01.jpg';

      final l1 = opt.optimizeUrl(raw, NetworkTier.l1ExtremeWeak);
      expect(l1, contains('w_180'));
      expect(l1, contains('format%2Cwebp'));
      expect(opt.shouldAutoDownloadImage(NetworkTier.l1ExtremeWeak), isFalse);

      final l2 = opt.optimizeUrl(raw, NetworkTier.l2Weak);
      expect(l2, contains('w_480'));
      expect(opt.shouldAutoDownloadImage(NetworkTier.l2Weak), isTrue);

      // 用户显式点原图时不裁剪
      expect(
          opt.optimizeUrl(raw, NetworkTier.l1ExtremeWeak,
              userRequestedFullHd: true),
          raw);
    });

    test('动态分片大小在弱网自动缩至 64KB，正常网络扩至 512KB', () {
      expect(
          ChunkedResumableUploader.selectDynamicChunkSize(NetworkTier.l2Weak),
          64 * 1024);
      expect(
          ChunkedResumableUploader.selectDynamicChunkSize(NetworkTier.l3Good),
          512 * 1024);
    });

    test('EdgeCloudRouter 场站局域网边缘可达时优先走 edge_lan，失联自动回落 cloud', () async {
      var edgeOnline = true;
      final router = EdgeCloudRouter(
        cloudBaseUrl: 'https://cloud.wind.cn',
        edgeBaseUrl: 'http://192.168.10.2:8081',
        prober: (url, _) async {
          if (url.contains('192.168.10.2')) {
            return (ok: edgeOnline, stationId: 'WF-GANSU-01', rttMs: 3);
          }
          return (ok: true, stationId: null, rttMs: 120);
        },
      );

      final r1 = await router.probeAndSelect();
      expect(r1.mode, RouteMode.edgeLan);
      expect(r1.edgeStationId, 'WF-GANSU-01');

      edgeOnline = false;
      final r2 = await router.probeAndSelect();
      expect(r2.mode, RouteMode.cloud);
      router.dispose();
    });

    test('HttpDnsResolver 持久化缓存与弱网 Stale-IP 宽限容忍', () async {
      final db = await FieldAppDatabase.openInMemory();
      var dohOnline = true;
      final resolver = HttpDnsResolver(
        db: db,
        defaultTtl: const Duration(milliseconds: 10),
        customDohFetcher: (host) async {
          if (!dohOnline) throw Exception('dns timeout');
          return ['10.20.30.40'];
        },
      );

      final first = await resolver.resolve('msg-api.wind.cn');
      expect(first, ['10.20.30.40']);

      // 等待过期并断网：弱网仍能秒级命中持久化 Stale-IP
      await Future<void>.delayed(const Duration(milliseconds: 25));
      dohOnline = false;
      final stale = await resolver.resolve('msg-api.wind.cn', allowStale: true);
      expect(stale, ['10.20.30.40']);

      await db.close();
    });
  });
}
