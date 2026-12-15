import '../network/network_quality_engine.dart';

/// 接收端弱网图片自适应降级 URL 构造器
///
/// 按当前网络等级自动拼接 CDN 裁剪/格式/质量参数：
/// - L0 离线：仅允许读取本地缓存；
/// - L1 极弱网：强制拉 180px 超轻 WebP 预览图（点击才拉高清）；
/// - L2 一般弱网：拉 480px WebP Q55；
/// - L3 正常网络：拉 1280px WebP Q80 或原图。
class CdnImageUrlOptimizer {
  const CdnImageUrlOptimizer();

  String optimizeUrl(
    String rawUrl,
    NetworkTier tier, {
    bool userRequestedFullHd = false,
  }) {
    if (rawUrl.isEmpty || userRequestedFullHd) return rawUrl;

    final processParam = switch (tier) {
      NetworkTier.l0Offline => 'image/resize,w_180/quality,q_35/format,webp',
      NetworkTier.l1ExtremeWeak =>
        'image/resize,w_180/quality,q_40/format,webp',
      NetworkTier.l2Weak => 'image/resize,w_480/quality,q_55/format,webp',
      NetworkTier.l3Good => 'image/resize,w_1280/quality,q_80/format,webp',
    };

    final uri = Uri.tryParse(rawUrl);
    if (uri == null) return rawUrl;
    final qp = Map<String, String>.from(uri.queryParameters);
    qp['x-oss-process'] = processParam;
    return uri.replace(queryParameters: qp).toString();
  }

  bool shouldAutoDownloadImage(NetworkTier tier) {
    // L0 与 L1 极弱网禁止自动下载大图，避免耗尽窄带，用户点击后再按需拉取
    return tier == NetworkTier.l2Weak || tier == NetworkTier.l3Good;
  }
}
