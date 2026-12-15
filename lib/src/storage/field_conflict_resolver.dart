/// 字段级差分 Patch 与三方冲突合并器
///
/// 核心原则：
/// 1. 离线修改巡检单绝不整对象覆盖，只提交相对 serverBaselineFields 发生变化的字段列表；
/// 2. 服务端检测到他人修改了不同字段 -> 自动三方合并成功；
/// 3. 服务端检测到他人修改了同一字段且值不同 -> 返回 409 CONFLICT_REVIEW 双方快照，由人工逐字段决策。
class FieldChange {
  final String fieldName;
  final String oldValue;
  final String newValue;

  const FieldChange({
    required this.fieldName,
    required this.oldValue,
    required this.newValue,
  });

  Map<String, dynamic> toJson() => {
        'field_name': fieldName,
        'old_value': oldValue,
        'new_value': newValue,
      };
}

class FieldConflictItem {
  final String fieldName;
  final String clientOldValue;
  final String clientNewValue;
  final String serverValue;
  final int serverFieldVersion;

  const FieldConflictItem({
    required this.fieldName,
    required this.clientOldValue,
    required this.clientNewValue,
    required this.serverValue,
    required this.serverFieldVersion,
  });

  factory FieldConflictItem.fromJson(Map<String, dynamic> m) =>
      FieldConflictItem(
        fieldName: m['field_name'] as String,
        clientOldValue: (m['client_old_value'] ?? '').toString(),
        clientNewValue: (m['client_new_value'] ?? '').toString(),
        serverValue: (m['server_value'] ?? '').toString(),
        serverFieldVersion: (m['server_field_version'] as num?)?.toInt() ?? 0,
      );
}

class ConflictReviewPayload {
  final String inspectionId;
  final int serverVersion;
  final Map<String, String> serverFields;
  final List<FieldConflictItem> conflicts;

  const ConflictReviewPayload({
    required this.inspectionId,
    required this.serverVersion,
    required this.serverFields,
    required this.conflicts,
  });

  factory ConflictReviewPayload.fromJson(Map<String, dynamic> m) =>
      ConflictReviewPayload(
        inspectionId: m['inspection_id'] as String,
        serverVersion: (m['server_version'] as num).toInt(),
        serverFields: (m['server_fields'] as Map<String, dynamic>)
            .map((k, v) => MapEntry(k, v.toString())),
        conflicts: (m['conflicts'] as List<dynamic>)
            .map((e) => FieldConflictItem.fromJson(e as Map<String, dynamic>))
            .toList(),
      );
}

enum ConflictChoice { keepLocal, acceptServer }

class FieldPatchConflictResolver {
  const FieldPatchConflictResolver();

  /// 计算客户端当前表单与服务端基线之间的最小字段级差分
  List<FieldChange> computeFieldPatch({
    required Map<String, String> serverBaseline,
    required Map<String, String> localEdited,
  }) {
    final changes = <FieldChange>[];
    final allKeys = <String>{...serverBaseline.keys, ...localEdited.keys};
    for (final key in allKeys) {
      final oldVal = serverBaseline[key] ?? '';
      final newVal = localEdited[key] ?? '';
      if (oldVal != newVal) {
        changes.add(
            FieldChange(fieldName: key, oldValue: oldVal, newValue: newVal));
      }
    }
    return changes;
  }

  /// 应用运维人员的逐字段合并选择，基于真正三方合并（serverBaseline + localFields + conflict.serverFields）
  /// 生成无冲突的新基线与最终提交 Patch，绝不将本地未修改的旧字段误覆盖远端更新。
  ({Map<String, String> mergedFields, List<FieldChange> resolvedChanges})
      applyManualChoices({
    required ConflictReviewPayload conflict,
    required Map<String, String> serverBaseline,
    required Map<String, String> localFields,
    required Map<String, ConflictChoice> decisions,
  }) {
    final merged = Map<String, String>.from(conflict.serverFields);
    final conflictKeys = conflict.conflicts.map((c) => c.fieldName).toSet();

    // 1. 仅叠加“本地相对旧基线确实修改过”且无冲突的字段；本地未改过的字段自动保留远端最新值
    for (final entry in localFields.entries) {
      final localChanged = (serverBaseline[entry.key] ?? '') != entry.value;
      if (localChanged && !conflictKeys.contains(entry.key)) {
        merged[entry.key] = entry.value;
      }
    }

    // 2. 再应用冲突字段的人工裁决（选择保留本地时优先取用户当前最新草稿值，避免多笔离线修改中回退到旧笔）
    for (final c in conflict.conflicts) {
      final choice = decisions[c.fieldName] ?? ConflictChoice.keepLocal;
      final latestLocal = localFields[c.fieldName];
      merged[c.fieldName] = choice == ConflictChoice.keepLocal
          ? (latestLocal ?? c.clientNewValue)
          : c.serverValue;
    }

    final patch = computeFieldPatch(
      serverBaseline: conflict.serverFields,
      localEdited: merged,
    );
    return (mergedFields: merged, resolvedChanges: patch);
  }
}
