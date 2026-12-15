## 0.1.1

- Fix Markdown rendering on `pub.dev` where `L0~L3` / `P0~P3` tildes were parsed as strikethrough (`L0–L3` / `P0–P3`).
- Add Author & Maintainer section in `README.md`.
- Format all Dart sources (`lib/`, `test/`, `example/`) with `dart format` for full `pub.dev` static-analysis score.

## 0.1.0

Initial public release of `resilient_network_kit` — an offline-first, weak-network resilient networking SDK for Flutter field and edge-cloud applications.

### Features

- **Transport & Routing**:
  - Native HTTP/3 QUIC transport via `cronet_http` (Android) and `cupertino_http` (`NSURLSession` on iOS/macOS) with isolated API and upload Dio pools.
  - `HttpDnsResolver` and `HappyEyeballsConnector` (v2) with fallback DNS pools.
  - `EdgeCloudRouter` for active-active edge-relay and cloud switching.
- **Network Quality & QoS**:
  - `NetworkQualityEngine` with L0–L3 network state classification and anti-flapping hysteresis.
  - `NetworkQoSScheduler` with P0–P3 priority lanes and weak-network concurrency throttling.
  - `TelemetryCollector` for end-to-end latency and reliability diagnostics.
- **Protocol & Compression**:
  - Compact 8-byte `BinaryFrame` framing and Protobuf wire codec (`FieldProtoCodec`).
  - `ZstdDictCodec` with bundled 32 KB static dictionary (`assets/dicts/field_v1.dict`) and graceful Gzip fallback.
- **Reliable Messaging & Offline Sync**:
  - `ResilientMessageEngine` with dual-channel delivery (WebSocket + HTTP/3 fallback on ACK timeout), adaptive heartbeats, and jittered reconnect backoff.
  - Durable `OutboxSyncWorker` with topological dependency draining, custom business executors, and `FieldConflictResolver` for three-way field-level conflict merging.
  - `ChunkedResumableUploader`, `MediaPipeline`, `OfflinePackManager`, and `BootstrapSyncService`.
- **Security & Local-First Storage**:
  - `AuthSessionManager` with SingleFlight 401 refresh, station RBAC checks, and 7-day offline grace sessions.
  - `FieldAppDatabase` backed by Drift + SQLCipher AES-256 encryption and `StorageGovernanceService` (LRU/TTL quota control).
