import 'dart:async';
import 'dart:convert';
import 'dart:io';
import 'package:drift/drift.dart';
import 'package:drift/native.dart';
import 'package:path/path.dart' as p;
import 'package:path_provider/path_provider.dart';
import 'package:sqlcipher_flutter_libs/sqlcipher_flutter_libs.dart';
import 'package:sqlite3/open.dart';

// ============================================================
// 强类型本地领域实体（Single Source of Truth）
// ============================================================

enum MessageSendState {
  queued(0), // 本地已存，等待信号
  sending(1), // 传输中
  sentAck(2), // 云端已确认落盘
  failedManual(3), // 业务/致命失败，需手动重试
  edgeBuffered(4); // 边缘网关已暂存，待回传云端确认

  const MessageSendState(this.code);
  final int code;

  static MessageSendState fromCode(int code) {
    for (final v in MessageSendState.values) {
      if (v.code == code) return v;
    }
    return MessageSendState.queued;
  }
}

class TurbineEntity {
  final String turbineId;
  final String stationId;
  final String name;
  final String status;
  final double activePowerKw;
  final double windSpeedMs;
  final int version;
  final int updatedAt;

  const TurbineEntity({
    required this.turbineId,
    required this.stationId,
    required this.name,
    required this.status,
    required this.activePowerKw,
    required this.windSpeedMs,
    required this.version,
    required this.updatedAt,
  });

  factory TurbineEntity.fromMap(Map<String, Object?> m) => TurbineEntity(
        turbineId: m['turbine_id'] as String,
        stationId: m['station_id'] as String,
        name: m['name'] as String,
        status: m['status'] as String,
        activePowerKw: (m['active_power_kw'] as num).toDouble(),
        windSpeedMs: (m['wind_speed_ms'] as num).toDouble(),
        version: (m['version'] as num).toInt(),
        updatedAt: (m['updated_at'] as num).toInt(),
      );
}

class MessageEntity {
  final String clientMsgId;
  final String? serverMsgId;
  final String convId;
  final int? seq;
  final String senderId;
  final int msgType;
  final String content;
  final MessageSendState sendState;
  final int createdAt;

  const MessageEntity({
    required this.clientMsgId,
    this.serverMsgId,
    required this.convId,
    this.seq,
    required this.senderId,
    required this.msgType,
    required this.content,
    required this.sendState,
    required this.createdAt,
  });

  factory MessageEntity.fromMap(Map<String, Object?> m) => MessageEntity(
        clientMsgId: m['client_msg_id'] as String,
        serverMsgId: m['server_msg_id'] as String?,
        convId: m['conv_id'] as String,
        seq: (m['seq'] as num?)?.toInt(),
        senderId: m['sender_id'] as String,
        msgType: (m['msg_type'] as num).toInt(),
        content: m['content'] as String,
        sendState: MessageSendState.fromCode((m['send_state'] as num).toInt()),
        createdAt: (m['created_at'] as num).toInt(),
      );
}

class OutboxMutationEntity {
  final String id;
  final String
      entityType; // 'message' | 'inspection' | 'alarm_ack' | 'media_complete'
  final String entityId;
  final int priority; // 0=P0, 1=P1, 2=P2, 3=P3
  final Uint8List payloadBytes;
  final String? dependsOnId;
  final String
      status; // 'PENDING' | 'IN_FLIGHT' | 'WAIT_NET' | 'EDGE_BUFFERED' | 'FAILED_FATAL'
  final int retryCount;
  final int nextRetryAt;
  final int createdAt;
  final String? lastError;
  final String ownerId;
  final bool everDispatched;

  const OutboxMutationEntity({
    required this.id,
    required this.entityType,
    required this.entityId,
    required this.priority,
    required this.payloadBytes,
    this.dependsOnId,
    required this.status,
    required this.retryCount,
    required this.nextRetryAt,
    required this.createdAt,
    this.lastError,
    this.ownerId = '',
    this.everDispatched = false,
  });

  factory OutboxMutationEntity.fromMap(Map<String, Object?> m) =>
      OutboxMutationEntity(
        id: m['id'] as String,
        entityType: m['entity_type'] as String,
        entityId: m['entity_id'] as String,
        priority: (m['priority'] as num).toInt(),
        payloadBytes: m['payload_bytes'] is Uint8List
            ? m['payload_bytes'] as Uint8List
            : Uint8List.fromList((m['payload_bytes'] as List<int>)),
        dependsOnId: m['depends_on_id'] as String?,
        status: m['status'] as String,
        retryCount: (m['retry_count'] as num).toInt(),
        nextRetryAt: (m['next_retry_at'] as num).toInt(),
        createdAt: (m['created_at'] as num).toInt(),
        lastError: m['last_error'] as String?,
        ownerId: (m['owner_id'] as String?) ?? '',
        everDispatched: ((m['ever_dispatched'] as num?)?.toInt() ?? 0) != 0,
      );
}

class InspectionEntity {
  final String inspectionId;
  final String stationId;
  final String turbineId;
  final int baseVersion;
  final Map<String, String> fields;
  final Map<String, String> serverBaselineFields;
  final String
      syncStatus; // 'SYNCED' | 'PENDING' | 'EDGE_BUFFERED' | 'CONFLICT_REVIEW'
  final String? conflictPayloadJson;
  final int updatedAt;
  final String? draftOwnerId;

  const InspectionEntity({
    required this.inspectionId,
    required this.stationId,
    required this.turbineId,
    required this.baseVersion,
    required this.fields,
    required this.serverBaselineFields,
    required this.syncStatus,
    this.conflictPayloadJson,
    required this.updatedAt,
    this.draftOwnerId,
  });

  factory InspectionEntity.fromMap(Map<String, Object?> m) {
    final fieldsMap =
        (jsonDecode(m['fields_json'] as String) as Map<String, dynamic>)
            .map((k, v) => MapEntry(k, v.toString()));
    final baseMap = (jsonDecode(m['server_baseline_json'] as String)
            as Map<String, dynamic>)
        .map((k, v) => MapEntry(k, v.toString()));
    return InspectionEntity(
      inspectionId: m['inspection_id'] as String,
      stationId: m['station_id'] as String,
      turbineId: m['turbine_id'] as String,
      baseVersion: (m['base_version'] as num).toInt(),
      fields: fieldsMap,
      serverBaselineFields: baseMap,
      syncStatus: m['sync_status'] as String,
      conflictPayloadJson: m['conflict_payload_json'] as String?,
      updatedAt: (m['updated_at'] as num).toInt(),
      draftOwnerId: m['draft_owner_id'] as String?,
    );
  }
}

class MediaTransferEntity {
  final String transferId;
  final String sha256;
  final String localPath;
  final String? thumbPath;
  final String? uploadId;
  final int totalBytes;
  final int chunkSize;
  final int totalChunks;
  final Set<int> uploadedChunks;
  final String
      status; // 'PENDING_INIT' | 'UPLOADING' | 'PAUSED_WEAK_NET' | 'COMPLETED' | 'FAILED'
  final String? serverFileUrl;
  final int updatedAt;
  final String ownerId;

  const MediaTransferEntity({
    required this.transferId,
    required this.sha256,
    required this.localPath,
    this.thumbPath,
    this.uploadId,
    required this.totalBytes,
    required this.chunkSize,
    required this.totalChunks,
    required this.uploadedChunks,
    required this.status,
    this.serverFileUrl,
    required this.updatedAt,
    this.ownerId = '',
  });

  double get progress =>
      totalChunks <= 0 ? 0.0 : uploadedChunks.length / totalChunks;

  factory MediaTransferEntity.fromMap(Map<String, Object?> m) {
    final list =
        (jsonDecode(m['uploaded_chunks_json'] as String) as List<dynamic>)
            .map((e) => (e as num).toInt())
            .toSet();
    return MediaTransferEntity(
      transferId: m['transfer_id'] as String,
      sha256: m['sha256'] as String,
      localPath: m['local_path'] as String,
      thumbPath: m['thumb_path'] as String?,
      uploadId: m['upload_id'] as String?,
      totalBytes: (m['total_bytes'] as num).toInt(),
      chunkSize: (m['chunk_size'] as num).toInt(),
      totalChunks: (m['total_chunks'] as num).toInt(),
      uploadedChunks: list,
      status: m['status'] as String,
      serverFileUrl: m['server_file_url'] as String?,
      updatedAt: (m['updated_at'] as num).toInt(),
      ownerId: (m['owner_id'] as String?) ?? '',
    );
  }
}

class SyncCursorEntity {
  final String scopeKey;
  final int lastSeq;
  final String? etag;
  final int lastSyncedAt;

  const SyncCursorEntity({
    required this.scopeKey,
    required this.lastSeq,
    this.etag,
    required this.lastSyncedAt,
  });
}

class DnsCacheEntry {
  final String host;
  final List<String> ips;
  final String preferredFamily; // 'ipv4' | 'ipv6' | 'auto'
  final int ttlExpireAt;
  final int updatedAt;

  const DnsCacheEntry({
    required this.host,
    required this.ips,
    required this.preferredFamily,
    required this.ttlExpireAt,
    required this.updatedAt,
  });

  bool isExpired(int nowMs) => nowMs >= ttlExpireAt;
}

class OfflinePackMeta {
  final String stationId;
  final int packVersion;
  final int turbineCount;
  final int inspectionCount;
  final int updatedAt;
  final Map<String, String> sopDocuments;

  const OfflinePackMeta({
    required this.stationId,
    required this.packVersion,
    required this.turbineCount,
    required this.inspectionCount,
    required this.updatedAt,
    required this.sopDocuments,
  });
}

// ============================================================
// Drift SQLite WAL 后台 Isolate 数据库（零 .g.dart 依赖直接编译运行）
// ============================================================

class FieldAppDatabase extends GeneratedDatabase {
  final StreamController<String> _changeBus =
      StreamController<String>.broadcast();
  bool _initialized = false;
  String? _activeOwnerId;
  bool _hasBoundAccount = false;

  String? get activeOwnerId => _activeOwnerId;

  /// 设置当前活跃操作员身份，用于多账号共享设备时隔离未提交草稿、未发布消息、待上传附件与待发 Outbox
  void setActiveOwnerId(String? ownerId) {
    final normalized = (ownerId == null || ownerId.isEmpty) ? null : ownerId;
    if (normalized != null) {
      _hasBoundAccount = true;
    }
    if (_activeOwnerId == normalized) return;
    _activeOwnerId = normalized;
    _notify('inspections');
    _notify('messages');
    _notify('outbox_mutations');
    _notify('media_transfers');
  }

  FieldAppDatabase._(super.e);

  /// 生产环境：使用 NativeDatabase.createInBackground 在独立 Isolate 执行全部 SQLite I/O，
  /// 并接入 sqlcipher_flutter_libs（Android/iOS AES-256 落盘真加密）+ 冷启动 IN_FLIGHT 崩溃自愈。
  static Future<FieldAppDatabase> openPersistent({
    String fileName = 'field_resilient_v1.sqlite',
    String? sqlCipherPassphrase,
  }) async {
    if (Platform.isAndroid) {
      await applyWorkaroundToOpenSqlCipherOnOldAndroidVersions();
      open.overrideFor(OperatingSystem.android, openCipherOnAndroid);
    }

    final dir = await getApplicationDocumentsDirectory();
    final dbFile = File(p.join(dir.path, fileName));
    final executor = NativeDatabase.createInBackground(
      dbFile,
      isolateSetup: () {
        if (Platform.isAndroid) {
          open.overrideFor(OperatingSystem.android, openCipherOnAndroid);
        }
      },
      setup: (rawDb) {
        if (sqlCipherPassphrase != null &&
            sqlCipherPassphrase.isNotEmpty &&
            (Platform.isAndroid || Platform.isIOS)) {
          final escaped = sqlCipherPassphrase.replaceAll("'", "''");
          rawDb.execute("PRAGMA key = '$escaped';");
          rawDb.execute('PRAGMA cipher_memory_security = ON;');
        }
        rawDb.execute('PRAGMA journal_mode = WAL;');
        rawDb.execute('PRAGMA synchronous = NORMAL;');
        rawDb.execute('PRAGMA busy_timeout = 5000;');
        rawDb.execute('PRAGMA cache_size = -16000;');
        rawDb.execute('PRAGMA foreign_keys = ON;');
      },
    );
    final db = FieldAppDatabase._(executor);
    await db.ensureInitialized();
    await db.recoverCrashedInFlightMutations();
    return db;
  }

  /// 单元测试与混沌仿真专用：纯内存 SQLite
  static Future<FieldAppDatabase> openInMemory() async {
    final executor = NativeDatabase.memory(
      setup: (rawDb) {
        rawDb.execute('PRAGMA foreign_keys = ON;');
      },
    );
    final db = FieldAppDatabase._(executor);
    await db.ensureInitialized();
    return db;
  }

  @override
  int get schemaVersion => 1;

  @override
  Iterable<TableInfo<Table, Object?>> get allTables => const [];

  void _notify(String table) {
    if (!_changeBus.isClosed) {
      _changeBus.add(table);
    }
  }

  Stream<T> _watchTable<T>(Set<String> tables, Future<T> Function() loader) {
    late StreamController<T> controller;
    StreamSubscription<String>? sub;

    Future<void> emit() async {
      try {
        final data = await loader();
        if (!controller.isClosed) controller.add(data);
      } catch (e, st) {
        if (!controller.isClosed) controller.addError(e, st);
      }
    }

    controller = StreamController<T>.broadcast(
      onListen: () {
        emit();
        sub = _changeBus.stream.where(tables.contains).listen((_) => emit());
      },
      onCancel: () async {
        await sub?.cancel();
      },
    );
    return controller.stream;
  }

  Future<void> _ensureColumn(String table, String columnDef) async {
    try {
      await customStatement('ALTER TABLE $table ADD COLUMN $columnDef');
    } catch (_) {
      // 列已存在时忽略（兼容老版本本地 SQLite 存量库无损升级）
    }
  }

  Future<void> ensureInitialized() async {
    if (_initialized) return;
    await customStatement('''
      CREATE TABLE IF NOT EXISTS outbox_mutations (
        id              TEXT PRIMARY KEY,
        entity_type     TEXT NOT NULL,
        entity_id       TEXT NOT NULL,
        priority        INTEGER NOT NULL DEFAULT 1,
        payload_bytes   BLOB NOT NULL,
        depends_on_id   TEXT,
        status          TEXT NOT NULL,
        retry_count     INTEGER NOT NULL DEFAULT 0,
        next_retry_at   INTEGER NOT NULL,
        created_at      INTEGER NOT NULL,
        last_error      TEXT,
        owner_id        TEXT NOT NULL DEFAULT '',
        ever_dispatched INTEGER NOT NULL DEFAULT 0
      )
    ''');
    await _ensureColumn(
        'outbox_mutations', "owner_id TEXT NOT NULL DEFAULT ''");
    await _ensureColumn(
        'outbox_mutations', 'ever_dispatched INTEGER NOT NULL DEFAULT 0');
    await customStatement(
      'CREATE INDEX IF NOT EXISTS idx_outbox_dispatch ON outbox_mutations(status, priority, next_retry_at)',
    );

    await customStatement('''
      CREATE TABLE IF NOT EXISTS sync_cursors (
        scope_key       TEXT PRIMARY KEY,
        last_seq        INTEGER NOT NULL DEFAULT 0,
        etag            TEXT,
        last_synced_at  INTEGER NOT NULL
      )
    ''');

    await customStatement('''
      CREATE TABLE IF NOT EXISTS messages (
        client_msg_id   TEXT PRIMARY KEY,
        server_msg_id   TEXT UNIQUE,
        conv_id         TEXT NOT NULL,
        seq             INTEGER,
        sender_id       TEXT NOT NULL,
        msg_type        INTEGER NOT NULL,
        content         TEXT NOT NULL,
        send_state      INTEGER NOT NULL,
        created_at      INTEGER NOT NULL
      )
    ''');
    await customStatement(
      'CREATE INDEX IF NOT EXISTS idx_msg_conv_order ON messages(conv_id, COALESCE(seq, 9223372036854775807), created_at)',
    );

    await customStatement('''
      CREATE TABLE IF NOT EXISTS turbines (
        turbine_id      TEXT PRIMARY KEY,
        station_id      TEXT NOT NULL,
        name            TEXT NOT NULL,
        status          TEXT NOT NULL,
        active_power_kw REAL NOT NULL,
        wind_speed_ms   REAL NOT NULL,
        version         INTEGER NOT NULL,
        updated_at      INTEGER NOT NULL
      )
    ''');
    await customStatement(
      'CREATE INDEX IF NOT EXISTS idx_turbines_station ON turbines(station_id, version)',
    );

    // FTS5 Trigram 离线全文搜索虚表（支持中英文任意 >=3 字符子串毫秒级倒排检索）
    await customStatement('''
      CREATE VIRTUAL TABLE IF NOT EXISTS turbines_fts USING fts5(
        turbine_id UNINDEXED,
        station_id,
        name,
        status,
        tokenize='trigram'
      )
    ''');

    await customStatement('''
      CREATE TABLE IF NOT EXISTS inspections (
        inspection_id         TEXT PRIMARY KEY,
        station_id            TEXT NOT NULL,
        turbine_id            TEXT NOT NULL,
        base_version          INTEGER NOT NULL,
        fields_json           TEXT NOT NULL,
        server_baseline_json  TEXT NOT NULL,
        sync_status           TEXT NOT NULL,
        conflict_payload_json TEXT,
        updated_at            INTEGER NOT NULL,
        draft_owner_id        TEXT
      )
    ''');
    await _ensureColumn('inspections', 'draft_owner_id TEXT');

    // 按 (owner_id, inspection_id) 独立存储每个操作员的私有未提交草稿，与共享服务器快照表 inspections 物理隔离 (R03)
    await customStatement('''
      CREATE TABLE IF NOT EXISTS inspection_drafts (
        owner_id              TEXT NOT NULL,
        inspection_id         TEXT NOT NULL,
        station_id            TEXT NOT NULL,
        turbine_id            TEXT NOT NULL,
        base_version          INTEGER NOT NULL,
        fields_json           TEXT NOT NULL,
        server_baseline_json  TEXT NOT NULL,
        sync_status           TEXT NOT NULL,
        conflict_payload_json TEXT,
        updated_at            INTEGER NOT NULL,
        PRIMARY KEY (owner_id, inspection_id)
      )
    ''');
    await customStatement(
      'CREATE INDEX IF NOT EXISTS idx_inspection_drafts_owner_station ON inspection_drafts(owner_id, station_id)',
    );

    await customStatement('''
      CREATE TABLE IF NOT EXISTS media_transfers (
        transfer_id           TEXT PRIMARY KEY,
        sha256                TEXT NOT NULL,
        local_path            TEXT NOT NULL,
        thumb_path            TEXT,
        upload_id             TEXT,
        total_bytes           INTEGER NOT NULL,
        chunk_size            INTEGER NOT NULL,
        total_chunks          INTEGER NOT NULL,
        uploaded_chunks_json  TEXT NOT NULL,
        status                TEXT NOT NULL,
        server_file_url       TEXT,
        updated_at            INTEGER NOT NULL,
        owner_id              TEXT NOT NULL DEFAULT ''
      )
    ''');
    await _ensureColumn('media_transfers', "owner_id TEXT NOT NULL DEFAULT ''");

    await customStatement('''
      CREATE TABLE IF NOT EXISTS dns_cache (
        host              TEXT PRIMARY KEY,
        ips_json          TEXT NOT NULL,
        preferred_family  TEXT NOT NULL DEFAULT 'auto',
        ttl_expire_at     INTEGER NOT NULL,
        updated_at        INTEGER NOT NULL
      )
    ''');

    await customStatement('''
      CREATE TABLE IF NOT EXISTS telemetry_events (
        event_id      TEXT PRIMARY KEY,
        payload_json  TEXT NOT NULL,
        created_at    INTEGER NOT NULL
      )
    ''');

    await customStatement('''
      CREATE TABLE IF NOT EXISTS offline_packs (
        station_id        TEXT PRIMARY KEY,
        pack_version      INTEGER NOT NULL,
        turbine_count     INTEGER NOT NULL,
        inspection_count  INTEGER NOT NULL,
        sop_docs_json     TEXT NOT NULL,
        updated_at        INTEGER NOT NULL
      )
    ''');

    _initialized = true;
  }

  // -------------------- Outbox 原子写入与拓扑查询 --------------------

  Future<void> enqueueOutbox(OutboxMutationEntity item) async {
    final effectiveOwner =
        item.ownerId.isNotEmpty ? item.ownerId : (_activeOwnerId ?? '');
    await customInsert(
      '''
      INSERT OR REPLACE INTO outbox_mutations
      (id, entity_type, entity_id, priority, payload_bytes, depends_on_id, status, retry_count, next_retry_at, created_at, last_error, owner_id, ever_dispatched)
      VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
      ''',
      variables: [
        Variable<String>(item.id),
        Variable<String>(item.entityType),
        Variable<String>(item.entityId),
        Variable<int>(item.priority),
        Variable<Uint8List>(item.payloadBytes),
        Variable<String>(item.dependsOnId),
        Variable<String>(item.status),
        Variable<int>(item.retryCount),
        Variable<int>(item.nextRetryAt),
        Variable<int>(item.createdAt),
        Variable<String>(item.lastError),
        Variable<String>(effectiveOwner),
        Variable<int>(item.everDispatched ? 1 : 0),
      ],
    );
    _notify('outbox_mutations');
  }

  /// 崩溃自愈：App 闪退或被系统强杀时，将上次滞留在 IN_FLIGHT 的任务复位为 PENDING 重新冲刷
  Future<int> recoverCrashedInFlightMutations() async {
    final affected = await customUpdate(
      '''
      UPDATE outbox_mutations
      SET status = 'PENDING',
          next_retry_at = ?,
          last_error = COALESCE(last_error, 'recovered_after_process_restart')
      WHERE status = 'IN_FLIGHT'
      ''',
      variables: [Variable<int>(DateTime.now().millisecondsSinceEpoch)],
    );
    if (affected > 0) {
      _notify('outbox_mutations');
    }
    return affected;
  }

  /// 查询满足以下条件的可执行 Outbox 任务：
  /// 1. status 为 PENDING / WAIT_NET（若 includeEdgeBuffered=true 则同时拉取需云端对账的 EDGE_BUFFERED）；
  /// 2. next_retry_at <= nowMs；
  /// 3. 无未完成的前置依赖（depends_on_id 已从 outbox 中完成并删除）；
  /// 4. 归属当前活跃操作员（owner_id 为空或等于 ownerId），杜绝跨账号代提交。
  Future<List<OutboxMutationEntity>> fetchReadyOutbox({
    required int nowMs,
    required int maxPriority,
    int limit = 20,
    bool includeEdgeBuffered = false,
    String? ownerId,
  }) async {
    final statusClause = includeEdgeBuffered
        ? "o.status IN ('PENDING', 'WAIT_NET', 'EDGE_BUFFERED')"
        : "o.status IN ('PENDING', 'WAIT_NET')";
    final effectiveOwner = ownerId ?? _activeOwnerId;
    final hasOwnerFilter = effectiveOwner != null && effectiveOwner.isNotEmpty;
    // 有活跃用户时仅允许无主任务或当前用户自己的任务；未登录时仅允许无主任务，绝不执行已归属某账号的待发变更
    final ownerClause = hasOwnerFilter
        ? "AND (o.owner_id = '' OR o.owner_id = ?)"
        : "AND o.owner_id = ''";
    final vars = <Variable<Object>>[
      Variable<int>(maxPriority),
      Variable<int>(nowMs),
      if (hasOwnerFilter) Variable<String>(effectiveOwner),
      Variable<int>(limit),
    ];
    final rows = await customSelect(
      '''
      SELECT o.* FROM outbox_mutations o
      WHERE $statusClause
        AND o.priority <= ?
        AND o.next_retry_at <= ?
        $ownerClause
        AND (
          o.depends_on_id IS NULL
          OR NOT EXISTS (
            SELECT 1 FROM outbox_mutations dep WHERE dep.id = o.depends_on_id
          )
        )
      ORDER BY o.priority ASC, o.created_at ASC
      LIMIT ?
      ''',
      variables: vars,
    ).get();
    return rows.map((r) => OutboxMutationEntity.fromMap(r.data)).toList();
  }

  /// 查询处于 EDGE_BUFFERED 状态且无未完成前置依赖的 Outbox 任务（供停留在场站内网时轮询边缘回执）
  Future<List<OutboxMutationEntity>> getEdgeBufferedOutbox({
    int maxPriority = 3,
    int limit = 20,
    String? ownerId,
  }) async {
    final effectiveOwner = ownerId ?? _activeOwnerId;
    final hasOwnerFilter = effectiveOwner != null && effectiveOwner.isNotEmpty;
    final ownerClause = hasOwnerFilter
        ? "AND (o.owner_id = '' OR o.owner_id = ?)"
        : "AND o.owner_id = ''";
    final vars = <Variable<Object>>[
      Variable<int>(maxPriority),
      if (hasOwnerFilter) Variable<String>(effectiveOwner),
      Variable<int>(limit),
    ];
    final rows = await customSelect(
      '''
      SELECT o.* FROM outbox_mutations o
      WHERE o.status = 'EDGE_BUFFERED'
        AND o.priority <= ?
        $ownerClause
        AND (
          o.depends_on_id IS NULL
          OR NOT EXISTS (
            SELECT 1 FROM outbox_mutations dep WHERE dep.id = o.depends_on_id
          )
        )
      ORDER BY o.next_retry_at ASC, o.priority ASC, o.created_at ASC
      LIMIT ?
      ''',
      variables: vars,
    ).get();
    return rows.map((r) => OutboxMutationEntity.fromMap(r.data)).toList();
  }

  /// 推进单条 Outbox 的下次轮询时间戳（供 EDGE_BUFFERED 回执公平轮转，避免前 20 条饿死后续记录，R10）
  Future<void> bumpOutboxNextRetryAt(String id, int nextRetryAt) async {
    await customUpdate(
      'UPDATE outbox_mutations SET next_retry_at = ? WHERE id = ?',
      variables: [Variable<int>(nextRetryAt), Variable<String>(id)],
    );
  }

  /// 原子领取一条 Outbox 任务为 IN_FLIGHT，并持久标记 ever_dispatched=1（已离开本机，不可无条件静默删除）
  Future<bool> tryClaimOutboxInFlight(String id) async {
    final affected = await customUpdate(
      '''
      UPDATE outbox_mutations
      SET status = 'IN_FLIGHT',
          ever_dispatched = 1
      WHERE id = ? AND status IN ('PENDING', 'WAIT_NET', 'EDGE_BUFFERED')
      ''',
      variables: [Variable<String>(id)],
    );
    if (affected > 0) {
      _notify('outbox_mutations');
    }
    return affected > 0;
  }

  /// 查询某业务实体归属当前操作员的全部未终结 Outbox 任务（按创建时间升序，严格隔离跨账号待发项，R03）
  Future<List<OutboxMutationEntity>> getActiveOutboxForEntity({
    required String entityType,
    required String entityId,
    String? ownerId,
  }) async {
    final effectiveOwner = ownerId ?? _activeOwnerId;
    final hasOwner = effectiveOwner != null && effectiveOwner.isNotEmpty;
    final String ownerClause;
    final vars = <Variable<Object>>[
      Variable<String>(entityType),
      Variable<String>(entityId),
    ];
    if (hasOwner) {
      ownerClause = "AND (owner_id = '' OR owner_id = ?)";
      vars.add(Variable<String>(effectiveOwner));
    } else if (_hasBoundAccount) {
      ownerClause = "AND owner_id = ''";
    } else {
      ownerClause = '';
    }
    final rows = await customSelect(
      '''
      SELECT * FROM outbox_mutations
      WHERE entity_type = ? AND entity_id = ? AND status != 'FAILED_FATAL'
        $ownerClause
      ORDER BY created_at ASC
      ''',
      variables: vars,
    ).get();
    return rows.map((r) => OutboxMutationEntity.fromMap(r.data)).toList();
  }

  Future<void> updateOutboxState({
    required String id,
    required String status,
    int? retryCount,
    int? nextRetryAt,
    String? lastError,
  }) async {
    await customUpdate(
      '''
      UPDATE outbox_mutations
      SET status = ?,
          retry_count = COALESCE(?, retry_count),
          next_retry_at = COALESCE(?, next_retry_at),
          last_error = ?
      WHERE id = ?
      ''',
      variables: [
        Variable<String>(status),
        Variable<int>(retryCount),
        Variable<int>(nextRetryAt),
        Variable<String>(lastError),
        Variable<String>(id),
      ],
    );
    _notify('outbox_mutations');
  }

  Future<void> deleteOutbox(String id) async {
    await customStatement('DELETE FROM outbox_mutations WHERE id = ?', [id]);
    _notify('outbox_mutations');
  }

  Stream<int> watchPendingOutboxCount() {
    return _watchTable({'outbox_mutations'}, () async {
      final owner = _activeOwnerId;
      if (owner != null && owner.isNotEmpty) {
        final r = await customSelect(
          "SELECT COUNT(*) AS c FROM outbox_mutations WHERE status != 'FAILED_FATAL' AND (owner_id = '' OR owner_id = ?)",
          variables: [Variable<String>(owner)],
        ).getSingle();
        return r.read<int>('c');
      }
      final r = await customSelect(
        "SELECT COUNT(*) AS c FROM outbox_mutations WHERE status != 'FAILED_FATAL'",
      ).getSingle();
      return r.read<int>('c');
    });
  }

  Stream<List<OutboxMutationEntity>> watchOutboxItems() {
    return _watchTable({'outbox_mutations'}, () async {
      final rows = await customSelect(
        'SELECT * FROM outbox_mutations ORDER BY priority ASC, created_at ASC LIMIT 100',
      ).get();
      return rows.map((r) => OutboxMutationEntity.fromMap(r.data)).toList();
    });
  }

  // -------------------- 消息原子写库 + 乐观上屏 + Seq 定序 --------------------

  /// 原子事务：同时写入 messages（立刻上屏）与 outbox_mutations（P0 待发送）
  Future<void> saveLocalMessageWithOutbox({
    required MessageEntity message,
    required OutboxMutationEntity outbox,
  }) async {
    await transaction(() async {
      await customInsert(
        '''
        INSERT OR REPLACE INTO messages
        (client_msg_id, server_msg_id, conv_id, seq, sender_id, msg_type, content, send_state, created_at)
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
        ''',
        variables: [
          Variable<String>(message.clientMsgId),
          Variable<String>(message.serverMsgId),
          Variable<String>(message.convId),
          Variable<int>(message.seq),
          Variable<String>(message.senderId),
          Variable<int>(message.msgType),
          Variable<String>(message.content),
          Variable<int>(message.sendState.code),
          Variable<int>(message.createdAt),
        ],
      );
      final effectiveOwner = outbox.ownerId.isNotEmpty
          ? outbox.ownerId
          : (message.senderId.isNotEmpty
              ? message.senderId
              : (_activeOwnerId ?? ''));
      await customInsert(
        '''
        INSERT OR REPLACE INTO outbox_mutations
        (id, entity_type, entity_id, priority, payload_bytes, depends_on_id, status, retry_count, next_retry_at, created_at, last_error, owner_id, ever_dispatched)
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        ''',
        variables: [
          Variable<String>(outbox.id),
          Variable<String>(outbox.entityType),
          Variable<String>(outbox.entityId),
          Variable<int>(outbox.priority),
          Variable<Uint8List>(outbox.payloadBytes),
          Variable<String>(outbox.dependsOnId),
          Variable<String>(outbox.status),
          Variable<int>(outbox.retryCount),
          Variable<int>(outbox.nextRetryAt),
          Variable<int>(outbox.createdAt),
          Variable<String>(outbox.lastError),
          Variable<String>(effectiveOwner),
          Variable<int>(outbox.everDispatched ? 1 : 0),
        ],
      );
    });
    _notify('messages');
    _notify('outbox_mutations');
  }

  Future<void> markMessageAcked({
    required String clientMsgId,
    required String serverMsgId,
    required int seq,
  }) async {
    await transaction(() async {
      await customUpdate(
        '''
        UPDATE messages
        SET server_msg_id = ?, seq = CASE WHEN ? > 0 THEN ? ELSE seq END, send_state = ?
        WHERE client_msg_id = ?
        ''',
        variables: [
          Variable<String>(serverMsgId),
          Variable<int>(seq),
          Variable<int>(seq),
          Variable<int>(MessageSendState.sentAck.code),
          Variable<String>(clientMsgId),
        ],
      );
      await customStatement(
          'DELETE FROM outbox_mutations WHERE id = ?', [clientMsgId]);
    });
    _notify('messages');
    _notify('outbox_mutations');
  }

  /// 边缘网关已暂存（尚未获得集团云端落盘确认）：
  /// 标记为 edgeBuffered，并保留 Outbox 跟踪记录，离开场站切回云端后继续幂等对账结清。
  Future<void> markMessageEdgeBuffered({
    required String clientMsgId,
    required String serverMsgId,
  }) async {
    await transaction(() async {
      await customUpdate(
        '''
        UPDATE messages
        SET server_msg_id = ?, send_state = ?
        WHERE client_msg_id = ? AND send_state != ?
        ''',
        variables: [
          Variable<String>(serverMsgId),
          Variable<int>(MessageSendState.edgeBuffered.code),
          Variable<String>(clientMsgId),
          Variable<int>(MessageSendState.sentAck.code),
        ],
      );
      await customUpdate(
        '''
        UPDATE outbox_mutations
        SET status = 'EDGE_BUFFERED',
            next_retry_at = ?,
            last_error = 'edge_buffered_awaiting_cloud_ack'
        WHERE id = ?
        ''',
        variables: [
          Variable<int>(DateTime.now().millisecondsSinceEpoch),
          Variable<String>(clientMsgId),
        ],
      );
    });
    _notify('messages');
    _notify('outbox_mutations');
  }

  Future<void> updateMessageState(
      String clientMsgId, MessageSendState state) async {
    await customUpdate(
      'UPDATE messages SET send_state = ? WHERE client_msg_id = ?',
      variables: [Variable<int>(state.code), Variable<String>(clientMsgId)],
    );
    _notify('messages');
  }

  Future<void> upsertSyncedMessages(List<MessageEntity> items,
      {String? convId, int? nextSeq}) async {
    if (items.isEmpty && nextSeq == null) return;
    await transaction(() async {
      for (final m in items) {
        await customInsert(
          '''
          INSERT INTO messages
          (client_msg_id, server_msg_id, conv_id, seq, sender_id, msg_type, content, send_state, created_at)
          VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
          ON CONFLICT(client_msg_id) DO UPDATE SET
            server_msg_id = excluded.server_msg_id,
            seq = excluded.seq,
            send_state = excluded.send_state
          ''',
          variables: [
            Variable<String>(m.clientMsgId),
            Variable<String>(m.serverMsgId),
            Variable<String>(m.convId),
            Variable<int>(m.seq),
            Variable<String>(m.senderId),
            Variable<int>(m.msgType),
            Variable<String>(m.content),
            Variable<int>(MessageSendState.sentAck.code),
            Variable<int>(m.createdAt),
          ],
        );
      }
      if (convId != null && nextSeq != null) {
        await customInsert(
          '''
          INSERT INTO sync_cursors (scope_key, last_seq, etag, last_synced_at)
          VALUES (?, ?, NULL, ?)
          ON CONFLICT(scope_key) DO UPDATE SET
            last_seq = MAX(sync_cursors.last_seq, excluded.last_seq),
            last_synced_at = excluded.last_synced_at
          ''',
          variables: [
            Variable<String>('conv:$convId'),
            Variable<int>(nextSeq),
            Variable<int>(DateTime.now().millisecondsSinceEpoch),
          ],
        );
      }
    });
    _notify('messages');
    _notify('sync_cursors');
  }

  Future<List<MessageEntity>> _queryVisibleMessages(String convId) async {
    final owner = _activeOwnerId;
    if (owner != null && owner.isNotEmpty) {
      // 仅展示已获中心确认的共享群消息，以及当前登录操作员自己的未发布本地消息 (R15)
      final rows = await customSelect(
        '''
        SELECT * FROM messages
        WHERE conv_id = ?
          AND (send_state = ? OR sender_id = ?)
        ORDER BY COALESCE(seq, 9223372036854775807) ASC, created_at ASC
        ''',
        variables: [
          Variable<String>(convId),
          Variable<int>(MessageSendState.sentAck.code),
          Variable<String>(owner),
        ],
      ).get();
      return rows.map((r) => MessageEntity.fromMap(r.data)).toList();
    }
    if (_hasBoundAccount) {
      final rows = await customSelect(
        '''
        SELECT * FROM messages
        WHERE conv_id = ?
          AND send_state = ?
        ORDER BY COALESCE(seq, 9223372036854775807) ASC, created_at ASC
        ''',
        variables: [
          Variable<String>(convId),
          Variable<int>(MessageSendState.sentAck.code),
        ],
      ).get();
      return rows.map((r) => MessageEntity.fromMap(r.data)).toList();
    }
    final rows = await customSelect(
      '''
      SELECT * FROM messages
      WHERE conv_id = ?
      ORDER BY COALESCE(seq, 9223372036854775807) ASC, created_at ASC
      ''',
      variables: [Variable<String>(convId)],
    ).get();
    return rows.map((r) => MessageEntity.fromMap(r.data)).toList();
  }

  Stream<List<MessageEntity>> watchMessages(String convId) {
    return _watchTable({'messages'}, () => _queryVisibleMessages(convId));
  }

  Future<List<MessageEntity>> getMessagesOnce(String convId) =>
      _queryVisibleMessages(convId);

  // -------------------- 同步游标 --------------------

  Future<SyncCursorEntity?> getCursor(String scopeKey) async {
    final row = await customSelect(
      'SELECT * FROM sync_cursors WHERE scope_key = ?',
      variables: [Variable<String>(scopeKey)],
    ).getSingleOrNull();
    if (row == null) return null;
    return SyncCursorEntity(
      scopeKey: row.read<String>('scope_key'),
      lastSeq: row.read<int>('last_seq'),
      etag: row.readNullable<String>('etag'),
      lastSyncedAt: row.read<int>('last_synced_at'),
    );
  }

  Future<void> upsertCursor({
    required String scopeKey,
    required int lastSeq,
    String? etag,
  }) async {
    await customInsert(
      '''
      INSERT INTO sync_cursors (scope_key, last_seq, etag, last_synced_at)
      VALUES (?, ?, ?, ?)
      ON CONFLICT(scope_key) DO UPDATE SET
        last_seq = MAX(sync_cursors.last_seq, excluded.last_seq),
        etag = COALESCE(excluded.etag, sync_cursors.etag),
        last_synced_at = excluded.last_synced_at
      ''',
      variables: [
        Variable<String>(scopeKey),
        Variable<int>(lastSeq),
        Variable<String>(etag),
        Variable<int>(DateTime.now().millisecondsSinceEpoch),
      ],
    );
    _notify('sync_cursors');
  }

  // -------------------- 风机台账 + FTS5 离线全文搜索 --------------------

  Future<void> upsertTurbines(List<TurbineEntity> items) async {
    if (items.isEmpty) return;
    var anyChanged = false;
    await transaction(() async {
      for (final t in items) {
        // 单调版本保护：晚到的旧离线包绝不得回退本地更新版本设备台账与 FTS5 搜索索引 (R12)
        final existing = await customSelect(
          'SELECT version FROM turbines WHERE turbine_id = ?',
          variables: [Variable<String>(t.turbineId)],
        ).getSingleOrNull();
        if (existing != null && existing.read<int>('version') > t.version) {
          continue;
        }
        await customInsert(
          '''
          INSERT OR REPLACE INTO turbines
          (turbine_id, station_id, name, status, active_power_kw, wind_speed_ms, version, updated_at)
          VALUES (?, ?, ?, ?, ?, ?, ?, ?)
          ''',
          variables: [
            Variable<String>(t.turbineId),
            Variable<String>(t.stationId),
            Variable<String>(t.name),
            Variable<String>(t.status),
            Variable<double>(t.activePowerKw),
            Variable<double>(t.windSpeedMs),
            Variable<int>(t.version),
            Variable<int>(t.updatedAt),
          ],
        );
        await customStatement(
            'DELETE FROM turbines_fts WHERE turbine_id = ?', [t.turbineId]);
        await customInsert(
          'INSERT INTO turbines_fts (turbine_id, station_id, name, status) VALUES (?, ?, ?, ?)',
          variables: [
            Variable<String>(t.turbineId),
            Variable<String>(t.stationId),
            Variable<String>(t.name),
            Variable<String>(t.status),
          ],
        );
        anyChanged = true;
      }
    });
    if (anyChanged) {
      _notify('turbines');
    }
  }

  Future<int> countTurbinesForStation(String stationId) async {
    final row = await customSelect(
      'SELECT COUNT(*) AS c FROM turbines WHERE station_id = ?',
      variables: [Variable<String>(stationId)],
    ).getSingle();
    return row.read<int>('c');
  }

  Future<int> countInspectionsForStation(String stationId) async {
    final list = await _loadVisibleInspections(stationId);
    return list.length;
  }

  Stream<List<TurbineEntity>> watchTurbines(String stationId,
      {String keyword = ''}) {
    return _watchTable({'turbines'}, () async {
      final q = keyword.trim();
      if (q.isEmpty) {
        final rows = await customSelect(
          'SELECT * FROM turbines WHERE station_id = ? ORDER BY turbine_id ASC',
          variables: [Variable<String>(stationId)],
        ).get();
        return rows.map((r) => TurbineEntity.fromMap(r.data)).toList();
      }
      // >=3 字符真走 FTS5 trigram 倒排索引 MATCH 毫秒检索；1~2 字符回退前缀/子串过滤
      if (q.length >= 3) {
        final escapedFts = '"${q.replaceAll('"', '""')}"';
        final rows = await customSelect(
          '''
          SELECT t.* FROM turbines t
          INNER JOIN turbines_fts f ON t.turbine_id = f.turbine_id
          WHERE t.station_id = ?
            AND turbines_fts MATCH ?
          ORDER BY t.turbine_id ASC
          ''',
          variables: [
            Variable<String>(stationId),
            Variable<String>(escapedFts),
          ],
        ).get();
        return rows.map((r) => TurbineEntity.fromMap(r.data)).toList();
      }

      final likePattern = '%$q%';
      final rows = await customSelect(
        '''
        SELECT * FROM turbines
        WHERE station_id = ?
          AND (turbine_id LIKE ? OR name LIKE ? OR status LIKE ?)
        ORDER BY turbine_id ASC
        ''',
        variables: [
          Variable<String>(stationId),
          Variable<String>(likePattern),
          Variable<String>(likePattern),
          Variable<String>(likePattern),
        ],
      ).get();
      return rows.map((r) => TurbineEntity.fromMap(r.data)).toList();
    });
  }

  // -------------------- 巡检工单与字段冲突 --------------------

  InspectionEntity _draftFromMap(Map<String, Object?> m) {
    final fieldsMap =
        (jsonDecode(m['fields_json'] as String) as Map<String, dynamic>)
            .map((k, v) => MapEntry(k, v.toString()));
    final baseMap = (jsonDecode(m['server_baseline_json'] as String)
            as Map<String, dynamic>)
        .map((k, v) => MapEntry(k, v.toString()));
    return InspectionEntity(
      inspectionId: m['inspection_id'] as String,
      stationId: m['station_id'] as String,
      turbineId: m['turbine_id'] as String,
      baseVersion: (m['base_version'] as num).toInt(),
      fields: fieldsMap,
      serverBaselineFields: baseMap,
      syncStatus: m['sync_status'] as String,
      conflictPayloadJson: m['conflict_payload_json'] as String?,
      updatedAt: (m['updated_at'] as num).toInt(),
      draftOwnerId: m['owner_id'] as String?,
    );
  }

  Future<void> _upsertDraftRow(String ownerId, InspectionEntity insp) async {
    await customInsert(
      '''
      INSERT OR REPLACE INTO inspection_drafts
      (owner_id, inspection_id, station_id, turbine_id, base_version, fields_json, server_baseline_json, sync_status, conflict_payload_json, updated_at)
      VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
      ''',
      variables: [
        Variable<String>(ownerId),
        Variable<String>(insp.inspectionId),
        Variable<String>(insp.stationId),
        Variable<String>(insp.turbineId),
        Variable<int>(insp.baseVersion),
        Variable<String>(jsonEncode(insp.fields)),
        Variable<String>(jsonEncode(insp.serverBaselineFields)),
        Variable<String>(insp.syncStatus),
        Variable<String>(insp.conflictPayloadJson),
        Variable<int>(insp.updatedAt),
      ],
    );
  }

  Future<void> _upsertServerInspectionRow(InspectionEntity insp) async {
    await customInsert(
      '''
      INSERT OR REPLACE INTO inspections
      (inspection_id, station_id, turbine_id, base_version, fields_json, server_baseline_json, sync_status, conflict_payload_json, updated_at, draft_owner_id)
      VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
      ''',
      variables: [
        Variable<String>(insp.inspectionId),
        Variable<String>(insp.stationId),
        Variable<String>(insp.turbineId),
        Variable<int>(insp.baseVersion),
        Variable<String>(jsonEncode(insp.fields)),
        Variable<String>(jsonEncode(insp.serverBaselineFields)),
        Variable<String>(insp.syncStatus),
        Variable<String>(insp.conflictPayloadJson),
        Variable<int>(insp.updatedAt),
        Variable<String>(
            insp.syncStatus == 'SYNCED' ? null : insp.draftOwnerId),
      ],
    );
  }

  Future<void> upsertInspection(InspectionEntity insp) async {
    final owner = insp.draftOwnerId?.isNotEmpty == true
        ? insp.draftOwnerId!
        : (_activeOwnerId ?? '');
    if (insp.syncStatus != 'SYNCED' && owner.isNotEmpty) {
      await _upsertDraftRow(owner, insp);
    } else {
      await _upsertServerInspectionRow(insp);
    }
    _notify('inspections');
  }

  /// 原子应用远端权威工单快照：
  /// 1. 若当前操作员对该工单持有未结清私有草稿（或存量非 SYNCED 行），跳过覆盖并返回 skippedDueToLocalDraft=true；
  /// 2. 远端版本号低于本地已确认 baseVersion（慢包晚到）时拒绝回退，保证单调前进。
  Future<({bool applied, bool skippedDueToLocalDraft})>
      applyRemoteInspectionSnapshot(
    InspectionEntity remote,
  ) async {
    var result = (applied: false, skippedDueToLocalDraft: false);
    await transaction(() async {
      final owner = _activeOwnerId;
      if (owner != null && owner.isNotEmpty) {
        final draftRow = await customSelect(
          'SELECT sync_status FROM inspection_drafts WHERE owner_id = ? AND inspection_id = ?',
          variables: [
            Variable<String>(owner),
            Variable<String>(remote.inspectionId)
          ],
        ).getSingleOrNull();
        if (draftRow != null &&
            draftRow.read<String>('sync_status') != 'SYNCED') {
          result = (applied: false, skippedDueToLocalDraft: true);
          return;
        }
      }
      final row = await customSelect(
        'SELECT * FROM inspections WHERE inspection_id = ?',
        variables: [Variable<String>(remote.inspectionId)],
      ).getSingleOrNull();
      if (row != null) {
        final local = InspectionEntity.fromMap(row.data);
        if (local.syncStatus != 'SYNCED') {
          result = (applied: false, skippedDueToLocalDraft: true);
          return;
        }
        if (remote.baseVersion < local.baseVersion) {
          result = (applied: false, skippedDueToLocalDraft: false);
          return;
        }
      }
      await customInsert(
        '''
        INSERT OR REPLACE INTO inspections
        (inspection_id, station_id, turbine_id, base_version, fields_json, server_baseline_json, sync_status, conflict_payload_json, updated_at, draft_owner_id)
        VALUES (?, ?, ?, ?, ?, ?, 'SYNCED', NULL, ?, NULL)
        ''',
        variables: [
          Variable<String>(remote.inspectionId),
          Variable<String>(remote.stationId),
          Variable<String>(remote.turbineId),
          Variable<int>(remote.baseVersion),
          Variable<String>(jsonEncode(remote.fields)),
          Variable<String>(jsonEncode(remote.serverBaselineFields)),
          Variable<int>(remote.updatedAt),
        ],
      );
      result = (applied: true, skippedDueToLocalDraft: false);
    });
    if (result.applied) {
      _notify('inspections');
    }
    return result;
  }

  /// 原子事务保存巡检单私有草稿 + Outbox 任务（支持同事务撤销仅归属当前操作员、从未发出过的旧任务）；
  /// 任一步失败整事务回滚，绝不留下无 Outbox 支撑的 PENDING 孤儿工单，也绝不干扰其他操作员草稿 (R03)。
  Future<void> saveInspectionWithOutboxAtomic({
    required InspectionEntity inspection,
    OutboxMutationEntity? outbox,
    List<String> cancelOutboxIds = const [],
  }) async {
    await transaction(() async {
      final actorOwner = outbox?.ownerId.isNotEmpty == true
          ? outbox!.ownerId
          : (inspection.draftOwnerId?.isNotEmpty == true
              ? inspection.draftOwnerId!
              : (_activeOwnerId ?? ''));

      for (final cid in cancelOutboxIds) {
        // 仅允许撤销归属本人且从未离开本机的 PENDING 任务；已发出的 WAIT_NET/IN_FLIGHT/EDGE_BUFFERED 或他人任务严禁删除
        if (actorOwner.isNotEmpty) {
          await customStatement(
            "DELETE FROM outbox_mutations WHERE id = ? AND status = 'PENDING' AND ever_dispatched = 0 AND retry_count = 0 AND (owner_id = '' OR owner_id = ?)",
            [cid, actorOwner],
          );
        } else {
          await customStatement(
            "DELETE FROM outbox_mutations WHERE id = ? AND status = 'PENDING' AND ever_dispatched = 0 AND retry_count = 0",
            [cid],
          );
        }
      }

      if (inspection.syncStatus == 'SYNCED') {
        if (actorOwner.isNotEmpty) {
          await customStatement(
            'DELETE FROM inspection_drafts WHERE owner_id = ? AND inspection_id = ?',
            [actorOwner, inspection.inspectionId],
          );
          final existingServer = await customSelect(
            'SELECT inspection_id FROM inspections WHERE inspection_id = ?',
            variables: [Variable<String>(inspection.inspectionId)],
          ).getSingleOrNull();
          if (existingServer == null) {
            await _upsertServerInspectionRow(inspection);
          }
        } else {
          await _upsertServerInspectionRow(inspection);
        }
      } else {
        if (actorOwner.isNotEmpty) {
          await _upsertDraftRow(actorOwner, inspection);
        } else {
          await _upsertServerInspectionRow(inspection);
        }
      }

      if (outbox != null) {
        final effectiveOwner =
            outbox.ownerId.isNotEmpty ? outbox.ownerId : actorOwner;
        await customInsert(
          '''
          INSERT OR REPLACE INTO outbox_mutations
          (id, entity_type, entity_id, priority, payload_bytes, depends_on_id, status, retry_count, next_retry_at, created_at, last_error, owner_id, ever_dispatched)
          VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
          ''',
          variables: [
            Variable<String>(outbox.id),
            Variable<String>(outbox.entityType),
            Variable<String>(outbox.entityId),
            Variable<int>(outbox.priority),
            Variable<Uint8List>(outbox.payloadBytes),
            Variable<String>(outbox.dependsOnId),
            Variable<String>(outbox.status),
            Variable<int>(outbox.retryCount),
            Variable<int>(outbox.nextRetryAt),
            Variable<int>(outbox.createdAt),
            Variable<String>(outbox.lastError),
            Variable<String>(effectiveOwner),
            Variable<int>(outbox.everDispatched ? 1 : 0),
          ],
        );
      }
    });
    _notify('inspections');
    _notify('outbox_mutations');
  }

  /// 原子提交人工 409 冲突裁决：
  /// 仅清理当前操作员该工单历史已失败父任务与已被新裁决吸收的子任务，绝不影响其他账号草稿。
  Future<void> resolveInspectionConflictAtomic({
    required InspectionEntity rebasedInspection,
    OutboxMutationEntity? resolutionOutbox,
  }) async {
    await transaction(() async {
      final actorOwner = resolutionOutbox?.ownerId.isNotEmpty == true
          ? resolutionOutbox!.ownerId
          : (rebasedInspection.draftOwnerId?.isNotEmpty == true
              ? rebasedInspection.draftOwnerId!
              : (_activeOwnerId ?? ''));

      if (actorOwner.isNotEmpty) {
        await customStatement(
          "DELETE FROM outbox_mutations WHERE entity_type = 'inspection' AND entity_id = ? AND (owner_id = '' OR owner_id = ?)",
          [rebasedInspection.inspectionId, actorOwner],
        );
      } else {
        await customStatement(
          "DELETE FROM outbox_mutations WHERE entity_type = 'inspection' AND entity_id = ?",
          [rebasedInspection.inspectionId],
        );
      }

      // 用本次冲突回执带回的权威服务端版本更新共享快照表 inspections（单调不回退）
      final existingServerRow = await customSelect(
        'SELECT base_version FROM inspections WHERE inspection_id = ?',
        variables: [Variable<String>(rebasedInspection.inspectionId)],
      ).getSingleOrNull();
      final existingServerVer =
          existingServerRow?.read<int>('base_version') ?? -1;
      if (rebasedInspection.baseVersion >= existingServerVer) {
        await _upsertServerInspectionRow(InspectionEntity(
          inspectionId: rebasedInspection.inspectionId,
          stationId: rebasedInspection.stationId,
          turbineId: rebasedInspection.turbineId,
          baseVersion: rebasedInspection.baseVersion,
          fields:
              Map<String, String>.from(rebasedInspection.serverBaselineFields),
          serverBaselineFields:
              Map<String, String>.from(rebasedInspection.serverBaselineFields),
          syncStatus: 'SYNCED',
          conflictPayloadJson: null,
          updatedAt: rebasedInspection.updatedAt,
          draftOwnerId: null,
        ));
      }

      if (rebasedInspection.syncStatus == 'SYNCED') {
        if (actorOwner.isNotEmpty) {
          await customStatement(
            'DELETE FROM inspection_drafts WHERE owner_id = ? AND inspection_id = ?',
            [actorOwner, rebasedInspection.inspectionId],
          );
        }
      } else {
        if (actorOwner.isNotEmpty) {
          await _upsertDraftRow(actorOwner, rebasedInspection);
        } else {
          await _upsertServerInspectionRow(rebasedInspection);
        }
      }

      if (resolutionOutbox != null) {
        final effectiveOwner = resolutionOutbox.ownerId.isNotEmpty
            ? resolutionOutbox.ownerId
            : actorOwner;
        await customInsert(
          '''
          INSERT OR REPLACE INTO outbox_mutations
          (id, entity_type, entity_id, priority, payload_bytes, depends_on_id, status, retry_count, next_retry_at, created_at, last_error, owner_id, ever_dispatched)
          VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
          ''',
          variables: [
            Variable<String>(resolutionOutbox.id),
            Variable<String>(resolutionOutbox.entityType),
            Variable<String>(resolutionOutbox.entityId),
            Variable<int>(resolutionOutbox.priority),
            Variable<Uint8List>(resolutionOutbox.payloadBytes),
            Variable<String>(null),
            Variable<String>(resolutionOutbox.status),
            Variable<int>(resolutionOutbox.retryCount),
            Variable<int>(resolutionOutbox.nextRetryAt),
            Variable<int>(resolutionOutbox.createdAt),
            Variable<String>(resolutionOutbox.lastError),
            Variable<String>(effectiveOwner),
            Variable<int>(0),
          ],
        );
      }
    });
    _notify('inspections');
    _notify('outbox_mutations');
  }

  /// 原子标记某操作员的巡检工单进入 409 CONFLICT_REVIEW 并将冲突任务标为 FAILED_FATAL
  Future<void> markInspectionConflict({
    required String outboxId,
    required String inspectionId,
    required String ownerId,
    required String conflictPayloadJson,
    required String lastError,
  }) async {
    await transaction(() async {
      final effectiveOwner =
          ownerId.isNotEmpty ? ownerId : (_activeOwnerId ?? '');
      InspectionEntity? existing;
      if (effectiveOwner.isNotEmpty) {
        final dRow = await customSelect(
          'SELECT * FROM inspection_drafts WHERE owner_id = ? AND inspection_id = ?',
          variables: [
            Variable<String>(effectiveOwner),
            Variable<String>(inspectionId)
          ],
        ).getSingleOrNull();
        if (dRow != null) {
          existing = _draftFromMap(dRow.data);
        }
      }
      if (existing == null) {
        final sRow = await customSelect(
          'SELECT * FROM inspections WHERE inspection_id = ?',
          variables: [Variable<String>(inspectionId)],
        ).getSingleOrNull();
        if (sRow != null) {
          existing = InspectionEntity.fromMap(sRow.data);
        }
      }
      if (existing != null) {
        final conflicted = InspectionEntity(
          inspectionId: existing.inspectionId,
          stationId: existing.stationId,
          turbineId: existing.turbineId,
          baseVersion: existing.baseVersion,
          fields: existing.fields,
          serverBaselineFields: existing.serverBaselineFields,
          syncStatus: 'CONFLICT_REVIEW',
          conflictPayloadJson: conflictPayloadJson,
          updatedAt: DateTime.now().millisecondsSinceEpoch,
          draftOwnerId: effectiveOwner.isNotEmpty
              ? effectiveOwner
              : existing.draftOwnerId,
        );
        if (effectiveOwner.isNotEmpty) {
          await _upsertDraftRow(effectiveOwner, conflicted);
        } else {
          await _upsertServerInspectionRow(conflicted);
        }
      }
      await customUpdate(
        '''
        UPDATE outbox_mutations
        SET status = 'FAILED_FATAL',
            last_error = ?
        WHERE id = ?
        ''',
        variables: [Variable<String>(lastError), Variable<String>(outboxId)],
      );
    });
    _notify('inspections');
    _notify('outbox_mutations');
  }

  /// 原子处理云端工单成功回执：
  /// 1. 读取刚完成任务的 owner_id 与变更内容并删除该任务；
  /// 2. 单调推进共享服务端快照表 inspections；
  /// 3. 若该操作员仍有剩余待发 Outbox：
  ///    - 基于 serverFields 叠加剩余意图（兼容部分回退）；
  ///    - 逐字段比对每条剩余任务记录的编辑时所见 old_value 与 serverFields（附 rebase_locked 不可逆锁），
  ///      只要任一字段与编辑时所见不一致，后续任意多次无关回执都无权抬高其 base_version，杜绝覆盖同事并发修改 (R02)。
  Future<void> completeInspectionOutboxAck({
    required String outboxId,
    required String inspectionId,
    required int serverVersion,
    required Map<String, String> serverFields,
    required int updatedAt,
  }) async {
    await transaction(() async {
      final ackedRow = await customSelect(
        'SELECT payload_bytes, owner_id FROM outbox_mutations WHERE id = ?',
        variables: [Variable<String>(outboxId)],
      ).getSingleOrNull();
      final ackedChanges = <String, String>{};
      var ackedOwner = _activeOwnerId ?? '';
      if (ackedRow != null) {
        final rowOwner = (ackedRow.data['owner_id'] as String?) ?? '';
        if (rowOwner.isNotEmpty) {
          ackedOwner = rowOwner;
        }
        try {
          final rawBytes = ackedRow.data['payload_bytes'];
          final bytes = rawBytes is Uint8List
              ? rawBytes
              : Uint8List.fromList(rawBytes as List<int>);
          final m = jsonDecode(utf8.decode(bytes)) as Map<String, dynamic>;
          final list = (m['changes'] as List<dynamic>?) ?? const [];
          for (final item in list) {
            final ch = item as Map<String, dynamic>;
            final name = ch['field_name']?.toString();
            if (name != null && name.isNotEmpty) {
              ackedChanges[name] = (ch['new_value'] ?? '').toString();
            }
          }
        } catch (_) {}
      }

      await customStatement(
          'DELETE FROM outbox_mutations WHERE id = ?', [outboxId]);

      InspectionEntity? existing;
      if (ackedOwner.isNotEmpty) {
        final dRow = await customSelect(
          'SELECT * FROM inspection_drafts WHERE owner_id = ? AND inspection_id = ?',
          variables: [
            Variable<String>(ackedOwner),
            Variable<String>(inspectionId)
          ],
        ).getSingleOrNull();
        if (dRow != null) {
          existing = _draftFromMap(dRow.data);
        }
      }
      final serverRow = await customSelect(
        'SELECT * FROM inspections WHERE inspection_id = ?',
        variables: [Variable<String>(inspectionId)],
      ).getSingleOrNull();
      final existingServer =
          serverRow != null ? InspectionEntity.fromMap(serverRow.data) : null;
      existing ??= existingServer;
      if (existing == null) return;

      // 始终以云端确认快照单调更新共享表 inspections
      if (existingServer == null ||
          serverVersion >= existingServer.baseVersion) {
        await _upsertServerInspectionRow(InspectionEntity(
          inspectionId: existing.inspectionId,
          stationId: existing.stationId,
          turbineId: existing.turbineId,
          baseVersion: serverVersion,
          fields: Map<String, String>.from(serverFields),
          serverBaselineFields: Map<String, String>.from(serverFields),
          syncStatus: 'SYNCED',
          conflictPayloadJson: null,
          updatedAt: updatedAt,
          draftOwnerId: null,
        ));
      }

      final remainingRows = ackedOwner.isNotEmpty
          ? await customSelect(
              '''
              SELECT * FROM outbox_mutations
              WHERE entity_type = 'inspection' AND entity_id = ? AND status != 'FAILED_FATAL'
                AND (owner_id = '' OR owner_id = ?)
              ORDER BY created_at ASC
              ''',
              variables: [
                Variable<String>(inspectionId),
                Variable<String>(ackedOwner)
              ],
            ).get()
          : await customSelect(
              '''
              SELECT * FROM outbox_mutations
              WHERE entity_type = 'inspection' AND entity_id = ? AND status != 'FAILED_FATAL'
              ORDER BY created_at ASC
              ''',
              variables: [Variable<String>(inspectionId)],
            ).get();
      final remaining = remainingRows
          .map((r) => OutboxMutationEntity.fromMap(r.data))
          .toList();

      if (remaining.isEmpty) {
        if (ackedOwner.isNotEmpty) {
          await customStatement(
            'DELETE FROM inspection_drafts WHERE owner_id = ? AND inspection_id = ?',
            [ackedOwner, inspectionId],
          );
        }
      } else {
        final expectedAfterAck =
            Map<String, String>.from(existing.serverBaselineFields)
              ..addAll(ackedChanges);

        final mergedLocalFields = Map<String, String>.from(serverFields);
        final remainingTargets = <String, String>{};
        for (final pending in remaining) {
          try {
            final pm = jsonDecode(utf8.decode(pending.payloadBytes))
                as Map<String, dynamic>;
            final changes = (pm['changes'] as List<dynamic>?) ?? const [];
            for (final c in changes) {
              final cm = c as Map<String, dynamic>;
              final fname = cm['field_name']?.toString();
              if (fname != null && fname.isNotEmpty) {
                remainingTargets[fname] = (cm['new_value'] ?? '').toString();
              }
            }
          } catch (_) {}
        }
        for (final entry in existing.fields.entries) {
          if (!remainingTargets.containsKey(entry.key) &&
              (expectedAfterAck[entry.key] ?? '') != entry.value) {
            mergedLocalFields[entry.key] = entry.value;
          }
        }
        mergedLocalFields.addAll(remainingTargets);

        final updatedDraft = InspectionEntity(
          inspectionId: existing.inspectionId,
          stationId: existing.stationId,
          turbineId: existing.turbineId,
          baseVersion: serverVersion,
          fields: mergedLocalFields,
          serverBaselineFields: Map<String, String>.from(serverFields),
          syncStatus: 'PENDING',
          conflictPayloadJson: null,
          updatedAt: existing.updatedAt,
          draftOwnerId:
              ackedOwner.isNotEmpty ? ackedOwner : existing.draftOwnerId,
        );
        if (ackedOwner.isNotEmpty) {
          await _upsertDraftRow(ackedOwner, updatedDraft);
        } else {
          await _upsertServerInspectionRow(updatedDraft);
        }

        // 按每条待发任务各自编辑时所见字段原值 old_value 判定是否允许重基 base_version：
        // 若任一字段在服务端已出现与 old_value 不一致的外部变化（且非更早待发任务自身将写入的字段），
        // 永久锁定 rebase_locked=true，防止后续多条无关回执再次抬高其 base_version 静默覆盖同事数据 (R02)。
        final fieldsTouchedByEarlierPending = <String>{};
        for (final pending in remaining) {
          final currentPendingFields = <String>{};
          if (pending.status == 'PENDING' || pending.status == 'WAIT_NET') {
            try {
              final payloadMap = jsonDecode(utf8.decode(pending.payloadBytes))
                  as Map<String, dynamic>;
              final changes =
                  (payloadMap['changes'] as List<dynamic>?) ?? const [];
              var alreadyLocked = payloadMap['rebase_locked'] == true;
              var safeToRebase = !alreadyLocked;
              var lockChanged = false;

              for (final c in changes) {
                final cm = c as Map<String, dynamic>;
                final fname = cm['field_name']?.toString() ?? '';
                if (fname.isEmpty) continue;
                currentPendingFields.add(fname);
                final actualServerVal = serverFields[fname] ?? '';
                final expectedOldVal = (cm['old_value'] ?? '').toString();
                if (actualServerVal != expectedOldVal) {
                  safeToRebase = false;
                  if (!fieldsTouchedByEarlierPending.contains(fname) &&
                      !alreadyLocked) {
                    payloadMap['rebase_locked'] = true;
                    alreadyLocked = true;
                    lockChanged = true;
                  }
                }
              }

              if (safeToRebase) {
                payloadMap['base_version'] = serverVersion;
                final newBytes =
                    Uint8List.fromList(utf8.encode(jsonEncode(payloadMap)));
                await customUpdate(
                  'UPDATE outbox_mutations SET payload_bytes = ? WHERE id = ?',
                  variables: [
                    Variable<Uint8List>(newBytes),
                    Variable<String>(pending.id)
                  ],
                );
              } else if (lockChanged) {
                final newBytes =
                    Uint8List.fromList(utf8.encode(jsonEncode(payloadMap)));
                await customUpdate(
                  'UPDATE outbox_mutations SET payload_bytes = ? WHERE id = ?',
                  variables: [
                    Variable<Uint8List>(newBytes),
                    Variable<String>(pending.id)
                  ],
                );
              }
            } catch (_) {}
          } else {
            try {
              final payloadMap = jsonDecode(utf8.decode(pending.payloadBytes))
                  as Map<String, dynamic>;
              final changes =
                  (payloadMap['changes'] as List<dynamic>?) ?? const [];
              for (final c in changes) {
                final fname =
                    (c as Map<String, dynamic>)['field_name']?.toString() ?? '';
                if (fname.isNotEmpty) currentPendingFields.add(fname);
              }
            } catch (_) {}
          }
          fieldsTouchedByEarlierPending.addAll(currentPendingFields);
        }
      }
    });
    _notify('inspections');
    _notify('outbox_mutations');
  }

  /// 标记巡检工单已被边缘网关暂存（尚未获得云端最终版本确认），保留 Outbox 跟踪记录
  Future<void> markInspectionEdgeBuffered({
    required String outboxId,
    required String inspectionId,
  }) async {
    await transaction(() async {
      final nowMs = DateTime.now().millisecondsSinceEpoch;
      final obRow = await customSelect(
        'SELECT owner_id FROM outbox_mutations WHERE id = ?',
        variables: [Variable<String>(outboxId)],
      ).getSingleOrNull();
      final owner = ((obRow?.data['owner_id'] as String?)?.isNotEmpty == true)
          ? (obRow!.data['owner_id'] as String)
          : (_activeOwnerId ?? '');
      var updatedDraft = 0;
      if (owner.isNotEmpty) {
        updatedDraft = await customUpdate(
          '''
          UPDATE inspection_drafts
          SET sync_status = 'EDGE_BUFFERED',
              updated_at = ?
          WHERE owner_id = ? AND inspection_id = ? AND sync_status != 'SYNCED'
          ''',
          variables: [
            Variable<int>(nowMs),
            Variable<String>(owner),
            Variable<String>(inspectionId),
          ],
        );
      }
      if (updatedDraft == 0) {
        await customUpdate(
          '''
          UPDATE inspections
          SET sync_status = 'EDGE_BUFFERED',
              updated_at = ?
          WHERE inspection_id = ? AND sync_status != 'SYNCED'
          ''',
          variables: [
            Variable<int>(nowMs),
            Variable<String>(inspectionId),
          ],
        );
      }
      await customUpdate(
        '''
        UPDATE outbox_mutations
        SET status = 'EDGE_BUFFERED',
            next_retry_at = ?,
            last_error = 'edge_buffered_awaiting_cloud_ack'
        WHERE id = ?
        ''',
        variables: [
          Variable<int>(nowMs),
          Variable<String>(outboxId),
        ],
      );
    });
    _notify('inspections');
    _notify('outbox_mutations');
  }

  Future<InspectionEntity?> getInspection(String inspectionId,
      {String? ownerId}) async {
    final effectiveOwner = ownerId ?? _activeOwnerId;
    if (effectiveOwner != null && effectiveOwner.isNotEmpty) {
      final draftRow = await customSelect(
        'SELECT * FROM inspection_drafts WHERE owner_id = ? AND inspection_id = ?',
        variables: [
          Variable<String>(effectiveOwner),
          Variable<String>(inspectionId)
        ],
      ).getSingleOrNull();
      if (draftRow != null) {
        return _draftFromMap(draftRow.data);
      }
    }
    final row = await customSelect(
      'SELECT * FROM inspections WHERE inspection_id = ?',
      variables: [Variable<String>(inspectionId)],
    ).getSingleOrNull();
    return row == null ? null : InspectionEntity.fromMap(row.data);
  }

  Future<List<InspectionEntity>> _loadVisibleInspections(
      String stationId) async {
    final serverRows = await customSelect(
      'SELECT * FROM inspections WHERE station_id = ? ORDER BY updated_at DESC',
      variables: [Variable<String>(stationId)],
    ).get();
    final owner = _activeOwnerId;
    final byId = <String, InspectionEntity>{};

    for (final r in serverRows) {
      final item = InspectionEntity.fromMap(r.data);
      final isForeignLegacyDraft = item.syncStatus != 'SYNCED' &&
          item.draftOwnerId != null &&
          item.draftOwnerId!.isNotEmpty &&
          item.draftOwnerId != owner;
      if (isForeignLegacyDraft) {
        if (item.baseVersion <= 0) continue;
        byId[item.inspectionId] = InspectionEntity(
          inspectionId: item.inspectionId,
          stationId: item.stationId,
          turbineId: item.turbineId,
          baseVersion: item.baseVersion,
          fields: Map<String, String>.from(item.serverBaselineFields),
          serverBaselineFields:
              Map<String, String>.from(item.serverBaselineFields),
          syncStatus: 'SYNCED',
          conflictPayloadJson: null,
          updatedAt: item.updatedAt,
          draftOwnerId: null,
        );
        continue;
      }
      byId[item.inspectionId] = item;
    }

    if (owner != null && owner.isNotEmpty) {
      final draftRows = await customSelect(
        'SELECT * FROM inspection_drafts WHERE owner_id = ? AND station_id = ?',
        variables: [Variable<String>(owner), Variable<String>(stationId)],
      ).get();
      for (final d in draftRows) {
        final draft = _draftFromMap(d.data);
        byId[draft.inspectionId] = draft;
      }
    }

    final out = byId.values.toList()
      ..sort((a, b) => b.updatedAt.compareTo(a.updatedAt));
    return out;
  }

  Stream<List<InspectionEntity>> watchInspections(String stationId) {
    return _watchTable(
        {'inspections'}, () => _loadVisibleInspections(stationId));
  }

  // -------------------- 大文件分片续传进度表 --------------------

  Future<void> upsertMediaTransfer(MediaTransferEntity transfer) async {
    final sortedChunks = transfer.uploadedChunks.toList()..sort();
    final effectiveOwner =
        transfer.ownerId.isNotEmpty ? transfer.ownerId : (_activeOwnerId ?? '');
    await customInsert(
      '''
      INSERT OR REPLACE INTO media_transfers
      (transfer_id, sha256, local_path, thumb_path, upload_id, total_bytes, chunk_size, total_chunks, uploaded_chunks_json, status, server_file_url, updated_at, owner_id)
      VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
      ''',
      variables: [
        Variable<String>(transfer.transferId),
        Variable<String>(transfer.sha256),
        Variable<String>(transfer.localPath),
        Variable<String>(transfer.thumbPath),
        Variable<String>(transfer.uploadId),
        Variable<int>(transfer.totalBytes),
        Variable<int>(transfer.chunkSize),
        Variable<int>(transfer.totalChunks),
        Variable<String>(jsonEncode(sortedChunks)),
        Variable<String>(transfer.status),
        Variable<String>(transfer.serverFileUrl),
        Variable<int>(transfer.updatedAt),
        Variable<String>(effectiveOwner),
      ],
    );
    _notify('media_transfers');
  }

  Future<MediaTransferEntity?> getMediaTransfer(String transferId) async {
    final row = await customSelect(
      'SELECT * FROM media_transfers WHERE transfer_id = ?',
      variables: [Variable<String>(transferId)],
    ).getSingleOrNull();
    return row == null ? null : MediaTransferEntity.fromMap(row.data);
  }

  Future<List<MediaTransferEntity>> getIncompleteMediaTransfers() async {
    final owner = _activeOwnerId;
    if (owner != null && owner.isNotEmpty) {
      final rows = await customSelect(
        "SELECT * FROM media_transfers WHERE status NOT IN ('COMPLETED', 'FAILED') AND (owner_id = '' OR owner_id = ?) ORDER BY updated_at ASC",
        variables: [Variable<String>(owner)],
      ).get();
      return rows.map((r) => MediaTransferEntity.fromMap(r.data)).toList();
    }
    if (_hasBoundAccount) {
      final rows = await customSelect(
        "SELECT * FROM media_transfers WHERE status NOT IN ('COMPLETED', 'FAILED') AND owner_id = '' ORDER BY updated_at ASC",
      ).get();
      return rows.map((r) => MediaTransferEntity.fromMap(r.data)).toList();
    }
    final rows = await customSelect(
      "SELECT * FROM media_transfers WHERE status NOT IN ('COMPLETED', 'FAILED') ORDER BY updated_at ASC",
    ).get();
    return rows.map((r) => MediaTransferEntity.fromMap(r.data)).toList();
  }

  Stream<List<MediaTransferEntity>> watchMediaTransfers() {
    return _watchTable({'media_transfers'}, () async {
      final owner = _activeOwnerId;
      if (owner != null && owner.isNotEmpty) {
        final rows = await customSelect(
          "SELECT * FROM media_transfers WHERE owner_id = '' OR owner_id = ? ORDER BY updated_at DESC LIMIT 50",
          variables: [Variable<String>(owner)],
        ).get();
        return rows.map((r) => MediaTransferEntity.fromMap(r.data)).toList();
      }
      if (_hasBoundAccount) {
        final rows = await customSelect(
          "SELECT * FROM media_transfers WHERE owner_id = '' ORDER BY updated_at DESC LIMIT 50",
        ).get();
        return rows.map((r) => MediaTransferEntity.fromMap(r.data)).toList();
      }
      final rows = await customSelect(
        'SELECT * FROM media_transfers ORDER BY updated_at DESC LIMIT 50',
      ).get();
      return rows.map((r) => MediaTransferEntity.fromMap(r.data)).toList();
    });
  }

  // -------------------- HttpDNS 持久化缓存 --------------------

  Future<DnsCacheEntry?> getDnsCache(String host) async {
    final row = await customSelect(
      'SELECT * FROM dns_cache WHERE host = ?',
      variables: [Variable<String>(host)],
    ).getSingleOrNull();
    if (row == null) return null;
    final ips = (jsonDecode(row.read<String>('ips_json')) as List<dynamic>)
        .map((e) => e.toString())
        .toList();
    return DnsCacheEntry(
      host: host,
      ips: ips,
      preferredFamily: row.read<String>('preferred_family'),
      ttlExpireAt: row.read<int>('ttl_expire_at'),
      updatedAt: row.read<int>('updated_at'),
    );
  }

  Future<void> saveDnsCache(DnsCacheEntry entry) async {
    await customInsert(
      '''
      INSERT OR REPLACE INTO dns_cache
      (host, ips_json, preferred_family, ttl_expire_at, updated_at)
      VALUES (?, ?, ?, ?, ?)
      ''',
      variables: [
        Variable<String>(entry.host),
        Variable<String>(jsonEncode(entry.ips)),
        Variable<String>(entry.preferredFamily),
        Variable<int>(entry.ttlExpireAt),
        Variable<int>(entry.updatedAt),
      ],
    );
  }

  // -------------------- 离线工作包元数据 --------------------

  Future<void> saveOfflinePackMeta(OfflinePackMeta meta) async {
    await customInsert(
      '''
      INSERT OR REPLACE INTO offline_packs
      (station_id, pack_version, turbine_count, inspection_count, sop_docs_json, updated_at)
      VALUES (?, ?, ?, ?, ?, ?)
      ''',
      variables: [
        Variable<String>(meta.stationId),
        Variable<int>(meta.packVersion),
        Variable<int>(meta.turbineCount),
        Variable<int>(meta.inspectionCount),
        Variable<String>(jsonEncode(meta.sopDocuments)),
        Variable<int>(meta.updatedAt),
      ],
    );
    _notify('offline_packs');
  }

  Future<OfflinePackMeta?> getOfflinePackMeta(String stationId) async {
    final row = await customSelect(
      'SELECT * FROM offline_packs WHERE station_id = ?',
      variables: [Variable<String>(stationId)],
    ).getSingleOrNull();
    if (row == null) return null;
    final sops =
        (jsonDecode(row.read<String>('sop_docs_json')) as Map<String, dynamic>)
            .map((k, v) => MapEntry(k, v.toString()));
    return OfflinePackMeta(
      stationId: stationId,
      packVersion: row.read<int>('pack_version'),
      turbineCount: row.read<int>('turbine_count'),
      inspectionCount: row.read<int>('inspection_count'),
      updatedAt: row.read<int>('updated_at'),
      sopDocuments: sops,
    );
  }

  // -------------------- 遥测本地缓冲 --------------------

  Future<void> insertTelemetryEvent(
      String eventId, Map<String, dynamic> payload) async {
    await customInsert(
      'INSERT OR IGNORE INTO telemetry_events (event_id, payload_json, created_at) VALUES (?, ?, ?)',
      variables: [
        Variable<String>(eventId),
        Variable<String>(jsonEncode(payload)),
        Variable<int>(DateTime.now().millisecondsSinceEpoch),
      ],
    );
  }

  Future<List<Map<String, dynamic>>> fetchTelemetryBatch(
      {int limit = 50}) async {
    final rows = await customSelect(
      'SELECT event_id, payload_json FROM telemetry_events ORDER BY created_at ASC LIMIT ?',
      variables: [Variable<int>(limit)],
    ).get();
    return rows
        .map((r) =>
            jsonDecode(r.read<String>('payload_json')) as Map<String, dynamic>)
        .toList();
  }

  Future<void> deleteTelemetryEvents(List<String> eventIds) async {
    if (eventIds.isEmpty) return;
    await transaction(() async {
      for (final id in eventIds) {
        await customStatement(
            'DELETE FROM telemetry_events WHERE event_id = ?', [id]);
      }
    });
  }

  /// 遥测缓冲表容量保护：超过 keepMax 条自动淘汰最旧记录
  Future<int> pruneOldTelemetry({int keepMax = 5000}) async {
    final countRow =
        await customSelect('SELECT COUNT(*) AS c FROM telemetry_events')
            .getSingle();
    final total = countRow.read<int>('c');
    if (total <= keepMax) return 0;
    final toDelete = total - keepMax;
    await customStatement(
      '''
      DELETE FROM telemetry_events
      WHERE event_id IN (
        SELECT event_id FROM telemetry_events ORDER BY created_at ASC LIMIT ?
      )
      ''',
      [toDelete],
    );
    return toDelete;
  }

  Future<void> runMaintenanceCheckpoint() async {
    try {
      await customStatement('PRAGMA wal_checkpoint(TRUNCATE);');
    } catch (_) {
      // 内存 SQLite 模式忽略 WAL checkpoint
    }
  }

  @override
  Future<void> close() async {
    await _changeBus.close();
    await super.close();
  }
}
