library;

export 'src/resilient_network_kit_client.dart';

// Auth & RBAC
export 'src/auth/auth_session_manager.dart';

// Network & Transport
export 'src/network/edge_cloud_router.dart';
export 'src/network/happy_eyeballs_connector.dart';
export 'src/network/http_dns_resolver.dart';
export 'src/network/native_http_client.dart';
export 'src/network/network_quality_engine.dart';
export 'src/network/qos_scheduler.dart';
export 'src/network/telemetry_collector.dart';

// Protocol & Compression
export 'src/protocol/binary_frame.dart';
export 'src/protocol/field_proto_codec.dart';
export 'src/protocol/zstd_dict_codec.dart';

// Messaging
export 'src/messaging/adaptive_heartbeat.dart';
export 'src/messaging/reconnect_policy.dart';
export 'src/messaging/resilient_message_engine.dart';
export 'src/messaging/system_push_bridge.dart';

// Media & Resumable Upload
export 'src/media/cdn_image_optimizer.dart';
export 'src/media/chunked_resumable_uploader.dart';
export 'src/media/media_pipeline.dart';
export 'src/media/native_background_transfer.dart';

// Local-First Storage & Conflict Resolution
export 'src/storage/app_database.dart';
export 'src/storage/field_conflict_resolver.dart';
export 'src/storage/storage_governance.dart';

// Offline Sync & Outbox
export 'src/sync/bootstrap_sync_service.dart';
export 'src/sync/offline_pack_manager.dart';
export 'src/sync/outbox_sync_worker.dart';

// Utilities
export 'src/utils/isolate_worker.dart';
export 'src/utils/ulid.dart';
