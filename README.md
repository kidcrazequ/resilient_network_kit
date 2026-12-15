# resilient_network_kit

[![pub package](https://img.shields.io/pub/v/resilient_network_kit.svg)](https://pub.dev/packages/resilient_network_kit)
[![CI](https://github.com/kidcrazequ/resilient_network_kit/actions/workflows/ci.yml/badge.svg)](https://github.com/kidcrazequ/resilient_network_kit/actions/workflows/ci.yml)
[![License: MIT](https://img.shields.io/badge/license-MIT-blue.svg)](https://github.com/kidcrazequ/resilient_network_kit/blob/main/LICENSE)

An **offline-first, weak-network resilient networking SDK** for Flutter applications operating in harsh field environments (energy storage stations, wind farms, industrial plants, underground sites, and edge-cloud deployments).

面向工业、风电、储能场站及户外弱网环境的 **Flutter 弱网与离线优先独立 SDK**，一站式封装弱网传输、L0–L3 网络感知、QoS 车道调度、Zstd 字典压缩、双通道可靠消息、持久化 Outbox 同步、分片断点续传、端-边-云双活路由与 SQLCipher 本地加密。

---

## Key Capabilities

| Layer | Capabilities |
| --- | --- |
| **Transport & Routing** | Native HTTP/3 QUIC (`cronet_http` on Android, `cupertino_http` / `NSURLSession` on iOS & macOS), isolated API/Upload Dio pools, `HttpDnsResolver`, `HappyEyeballsConnector` (v2), and `EdgeCloudRouter` (edge-relay + cloud active-active switching). |
| **Network Intelligence & QoS** | `NetworkQualityEngine` (EWMA RTT, sliding-window failure rate, uplink throughput, hysteresis L0–L3 tiers), `NetworkQoSScheduler` (P0–P3 priority lanes that pause media under weak networks to protect text/control traffic), and `TelemetryCollector`. |
| **Protocol & Compression** | Compact 8-byte `BinaryFrame`, `FieldProtoCodec` (Protobuf wire format), and `ZstdDictCodec` bundled with a 32 KB static dictionary (`assets/dicts/field_v1.dict`) plus transparent Gzip fallback. |
| **Reliable Messaging & Offline Sync** | `ResilientMessageEngine` (WebSocket + HTTP/3 dual-channel ACK failover, adaptive heartbeat, jittered reconnect), durable `OutboxSyncWorker` with topological dependency draining, `FieldConflictResolver` (3-way field-level merge), `ChunkedResumableUploader`, `OfflinePackManager`, and `BootstrapSyncService`. |
| **Security & Storage** | `AuthSessionManager` (SingleFlight 401 token refresh, station RBAC, 7-day offline grace window), `FieldAppDatabase` (Drift + SQLCipher AES-256), and `StorageGovernanceService` (LRU/TTL quota control). |

## Network Degradation Tiers (L0–L3)

| Tier | Condition | SDK Behavior |
| --- | --- | --- |
| **L3 Good** | Healthy RTT & low failure rate | Full-speed HTTP/3 + WebSocket, concurrent media upload & background sync. |
| **L2 Weak** | Elevated RTT or packet loss | Throttled background concurrency, aggressive image compression, smaller upload chunks. |
| **L1 Extreme Weak** | High loss or uplink < 30 KB/s | Survival mode: pauses heavy media lanes (P2/P3), reserves bandwidth for P0/P1 text/work-orders, enables Zstd dictionary compression. |
| **L0 Offline** | Consecutive connection failures / blackhole | Zero-block local writes to SQLCipher + durable Outbox queue; automatic edge-relay probe & instant drain upon recovery. |

---

## Installation

Add `resilient_network_kit` to your `pubspec.yaml`:

```bash
flutter pub add resilient_network_kit
```

Or manually:

```yaml
dependencies:
  resilient_network_kit: ^0.1.1
```

---

## Quick Start

```dart
import 'dart:convert';
import 'dart:typed_data';

import 'package:resilient_network_kit/resilient_network_kit.dart';

Future<void> main() async {
  final kit = await ResilientNetworkKit.initialize(
    ResilientNetworkConfig(
      cloudBaseUrl: 'https://msg-api.example.com',
      uploadBaseUrl: 'https://upload.example.com',
      edgeBaseUrl: 'https://edge.station.local:8443',
      stationId: 'STATION-01',
      zstdDictAsset: 'packages/resilient_network_kit/assets/dicts/field_v1.dict',
      customOutboxExecutors: {
        'work_order': (mutation) async {
          // Execute your domain-specific sync call when online
          final body = utf8.decode(mutation.payloadBytes);
          await kitApiSync(mutation.entityId, body);
        },
      },
    ),
  );

  // Enqueue an offline-safe mutation (persisted locally before network send)
  await kit.enqueueOutboxMutation(
    mutationId: Ulid.next(),
    entityType: 'work_order',
    entityId: 'WO-1001',
    payloadBytes: Uint8List.fromList(
      utf8.encode(jsonEncode({'status': 'in_progress'})),
    ),
  );

  // Observe L0-L3 network tier transitions
  kit.qualityEngine.stream.listen((snapshot) {
    print('Tier=${snapshot.tier.code} RTT=${snapshot.ewmaRttMs}ms');
  });
}
```

See the full runnable example in [`example/lib/main.dart`](https://github.com/kidcrazequ/resilient_network_kit/blob/main/example/lib/main.dart).

---

## 中文核心特性速览

- **传输层**：原生 HTTP/3 QUIC（Android Cronet / iOS & macOS NSURLSession）+ 业务与上传双连接池隔离 + HttpDNS + Happy Eyeballs v2 + 端-边-云双活路由。
- **弱网感知与调度**：L0–L3 四态滞回防抖感知大脑 + P0–P3 优先级 QoS 车道调度（弱网自动暂停大图保护文字与控制指令）+ 全链路遥测。
- **协议与字典压缩**：8 字节 `BinaryFrame` + Protobuf Wire 编解码 + 内置 32 KB Zstd 静态字典（自动兼容 Gzip 降级）。
- **可靠消息与离线同步**：WS + HTTP/3 双通道可靠消息引擎 + 持久化 Outbox 拓扑冲刷 + 字段级三方冲突合并 + 动态分片断点续传。
- **安全与本地治理**：SingleFlight 401 令牌续期 + 7 天离线宽限会话 + SQLCipher AES-256 本地加密 + LRU/TTL 存储配额治理。

---

## Author & Maintainer

- **Author**: kian ([@kidcrazequ](https://github.com/kidcrazequ))
- **GitHub**: [github.com/kidcrazequ](https://github.com/kidcrazequ)

## Contributing & Issues

- Source code: [github.com/kidcrazequ/resilient_network_kit](https://github.com/kidcrazequ/resilient_network_kit)
- Bug reports & feature requests: [GitHub Issues](https://github.com/kidcrazequ/resilient_network_kit/issues)

## License

Released under the [MIT License](https://github.com/kidcrazequ/resilient_network_kit/blob/main/LICENSE).
