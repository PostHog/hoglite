package hoglite

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"net/http"
	"strings"
	"time"

	"github.com/google/uuid"
)

type alterTableReq struct {
	TableUUID      string                `json:"table_uuid"`
	BaseSnapshotID *int64                `json:"base_snapshot_id,omitempty"`
	Op             string                `json:"op"`
	NewName        string                `json:"new_name,omitempty"`
	Column         *createTableColumnReq `json:"column,omitempty"`
	From           string                `json:"from,omitempty"`
	To             string                `json:"to,omitempty"`
	Name           string                `json:"name,omitempty"`
	Type           string                `json:"type,omitempty"`
	TypeParams     json.RawMessage       `json:"type_params,omitempty"`
}

type truncateTableReq struct {
	TableUUID string `json:"table_uuid"`
}

type truncateTableResp struct {
	SnapshotID int64  `json:"snapshot_id"`
	TableUUID  string `json:"table_uuid"`
}

func isWideningScopedTypeChange(fromType string, fromParamsRaw any, toType string, toParams json.RawMessage) bool {
	if fromType == toType && fromType != "decimal" {
		return false
	}
	switch fromType {
	case "int8":
		return toType == "int16" || toType == "int" || toType == "long"
	case "int16":
		return toType == "int" || toType == "long"
	case "int":
		return toType == "long"
	case "uint8":
		return toType == "uint16" || toType == "uint32" || toType == "uint64"
	case "uint16":
		return toType == "uint32" || toType == "uint64"
	case "uint32":
		return toType == "uint64"
	case "float":
		return toType == "double"
	case "decimal":
		if toType != "decimal" {
			return false
		}
		fp, fs, ok1 := parseDecimalPrecisionScale(fromParamsRaw)
		tp, ts, ok2 := parseDecimalPrecisionScale(string(toParams))
		return ok1 && ok2 && fs == ts && tp > fp && tp <= 38
	default:
		return false
	}
}

func parseDecimalPrecisionScale(raw any) (int64, int64, bool) {
	s, ok := raw.(string)
	if !ok || strings.TrimSpace(s) == "" {
		return 0, 0, false
	}
	var m map[string]any
	if err := json.Unmarshal([]byte(s), &m); err != nil {
		return 0, 0, false
	}
	p, ok1 := m["precision"].(float64)
	sc, ok2 := m["scale"].(float64)
	if !ok1 || !ok2 || p != float64(int64(p)) || sc != float64(int64(sc)) {
		return 0, 0, false
	}
	pi, si := int64(p), int64(sc)
	if pi < 1 || pi > 38 || si < 0 || si > pi {
		return 0, 0, false
	}
	return pi, si, true
}

func (s *Server) alterScopedTable(w http.ResponseWriter, r *http.Request, target scopedMetadataTarget, rsa *readSessionAuthority, t *Tenant, getManifest func(context.Context) (*Manifest, error)) {
	if !rsa.writable {
		scopedNamespaceRefusal(w, http.StatusForbidden)
		return
	}
	containmentClauseN, containmentArgsN, ok := rsa.containmentSQL("n")
	if !ok {
		scopedNamespaceRefusal(w, http.StatusNotFound)
		return
	}
	if s.auth.readSession.isReadOnlyNamespace(target.namespace) {
		scopedNamespaceRefusal(w, http.StatusForbidden)
		return
	}
	var req alterTableReq
	if !decodeScopedJSONBody(w, r, &req) || !isCanonicalLowerUUID(req.TableUUID) {
		scopedNamespaceRefusal(w, http.StatusBadRequest)
		return
	}
	if req.BaseSnapshotID != nil && *req.BaseSnapshotID < 0 {
		scopedNamespaceRefusal(w, http.StatusBadRequest)
		return
	}
	var addColumnNodes int
	switch req.Op {
	case "rename_table":
		if !scopedIdentifierRe.MatchString(req.NewName) {
			scopedNamespaceRefusal(w, http.StatusBadRequest)
			return
		}
	case "add_column":
		if req.Column == nil {
			scopedNamespaceRefusal(w, http.StatusBadRequest)
			return
		}
		n, valid := validateScopedColumns([]createTableColumnReq{*req.Column}, true)
		if !valid {
			scopedNamespaceRefusal(w, http.StatusBadRequest)
			return
		}
		addColumnNodes = n
	case "rename_column":
		if !scopedIdentifierRe.MatchString(req.From) || !scopedIdentifierRe.MatchString(req.To) ||
			strings.HasPrefix(strings.ToLower(req.To), "_hog") || req.From == req.To {
			scopedNamespaceRefusal(w, http.StatusBadRequest)
			return
		}
	case "drop_column":
		if !scopedIdentifierRe.MatchString(req.Name) {
			scopedNamespaceRefusal(w, http.StatusBadRequest)
			return
		}
	case "set_column_type":
		if !scopedIdentifierRe.MatchString(req.Name) || !scopedColumnTypes[req.Type] {
			scopedNamespaceRefusal(w, http.StatusBadRequest)
			return
		}
		if len(req.TypeParams) > 0 {
			if _, ok := parseScopedTypeParams(string(req.TypeParams)); !ok {
				scopedNamespaceRefusal(w, http.StatusBadRequest)
				return
			}
		}
	default:
		scopedNamespaceRefusal(w, http.StatusBadRequest)
		return
	}
	if status := s.scopedNamespaceOwned(r.Context(), target.tenant, t, getManifest); status != 0 {
		scopedNamespaceRefusal(w, status)
		return
	}

	// For add_column, pre-read the live schema and verify that the resulting
	// encoded table response fits within scopedTableResponseLimit before
	// committing, fencing the write transaction on schema_version against races.
	var observedSchemaVersion int64
	if req.Op == "add_column" {
		preArgs := make([]any, 0, 3+len(containmentArgsN))
		preArgs = append(preArgs, target.catalog, target.namespace)
		preArgs = append(preArgs, containmentArgsN...)
		preArgs = append(preArgs, target.table)
		preRes, _, err := t.SubmitTxCtx(r.Context(), TxRequest{
			Stmts: []Statement{
				{
					SQL: fmt.Sprintf(`SELECT t.table_uuid, t.schema_version, t.next_field_id FROM meta AS m
JOIN namespaces AS n ON 1 = 1
JOIN tables AS t ON t.namespace_id = n.id
WHERE m.id = 1 AND m.name = ? COLLATE BINARY AND m.dropping = 0
  AND n.name = ? COLLATE BINARY AND n.dropped_snapshot IS NULL
  AND %s
  AND t.name = ? COLLATE BINARY AND t.dropped_snapshot IS NULL
LIMIT 1`, containmentClauseN),
					Args: preArgs,
				},
				{
					SQL: `SELECT c.field_id, c.parent_field_id, c.ordinal, c.name, c.type,
       c.type_params_json, c.nullable, c.comment
FROM columns AS c
JOIN tables AS t ON c.table_id = t.id
WHERE t.table_uuid = ? COLLATE BINARY AND t.dropped_snapshot IS NULL
  AND c.end_snapshot IS NULL
ORDER BY c.parent_field_id IS NOT NULL, c.parent_field_id, c.ordinal, c.field_id`,
					Args: []any{req.TableUUID},
				},
			},
		})
		if err != nil {
			if isMissingScopedSchemaError(err) {
				scopedNamespaceRefusal(w, http.StatusNotFound)
			} else {
				scopedNamespaceRefusal(w, http.StatusServiceUnavailable)
			}
			return
		}
		if len(preRes) != 2 || len(preRes[0].Rows) != 1 || len(preRes[0].Rows[0]) != 3 {
			scopedNamespaceRefusal(w, http.StatusNotFound)
			return
		}
		liveUUID, ok1 := preRes[0].Rows[0][0].(string)
		schemaVer, ok2 := preRes[0].Rows[0][1].(int64)
		nextFieldID, ok3 := preRes[0].Rows[0][2].(int64)
		if !ok1 || !ok2 || !ok3 {
			scopedNamespaceRefusal(w, http.StatusServiceUnavailable)
			return
		}
		if liveUUID != req.TableUUID {
			scopedNamespaceRefusal(w, http.StatusConflict)
			return
		}
		observedSchemaVersion = schemaVer
		existingCols, ok := assembleScopedColumns(preRes[1].Rows)
		if !ok {
			scopedNamespaceRefusal(w, http.StatusServiceUnavailable)
			return
		}
		_, addDTOs := flattenScopedColumns([]createTableColumnReq{*req.Column}, nextFieldID)
		var nextOrdinal int64
		for _, col := range existingCols {
			if col.Ordinal >= nextOrdinal {
				nextOrdinal = col.Ordinal + 1
			}
		}
		addDTOs[0].Ordinal = nextOrdinal
		previewCols := make([]scopedColumnDTO, 0, len(existingCols)+1)
		previewCols = append(previewCols, existingCols...)
		previewCols = append(previewCols, addDTOs...)
		maxInt := int64(math.MaxInt64)
		preview, err := json.Marshal(scopedTableDTO{
			NamespaceID:    math.MaxInt64,
			Namespace:      target.namespace,
			Containment:    &scopedNamespaceContainment{Field: rsa.predicateField, Value: math.MaxInt64},
			TableID:        math.MaxInt64,
			TableUUID:      req.TableUUID,
			Name:           target.table,
			ReadSnapshotID: math.MaxInt64,
			Columns:        previewCols,
			RecordCount:    &maxInt,
			FileCount:      &maxInt,
			FileSizeBytes:  &maxInt,
			DeleteCount:    &maxInt,
		})
		if err != nil || len(preview) > scopedTableResponseLimit {
			scopedNamespaceRefusal(w, http.StatusBadRequest)
			return
		}
	}

	// For set_column_type, pre-read the live column's current version and type so we can strictly
	// validate widening promotions and fence the write transaction against concurrent type changes.
	var observedFieldID, observedBeginSnap int64
	var observedType, observedTypeParams string
	if req.Op == "set_column_type" {
		preArgs := make([]any, 0, 4+len(containmentArgsN))
		preArgs = append(preArgs, target.catalog, target.namespace)
		preArgs = append(preArgs, containmentArgsN...)
		preArgs = append(preArgs, target.table, req.TableUUID, req.Name)
		preRes, _, err := t.SubmitTxCtx(r.Context(), TxRequest{
			Stmts: []Statement{{
				SQL: fmt.Sprintf(`SELECT c.field_id, c.begin_snapshot, c.type, c.type_params_json FROM meta AS m
JOIN namespaces AS n ON 1 = 1
JOIN tables AS t ON t.namespace_id = n.id
JOIN columns AS c ON c.table_id = t.id
WHERE m.id = 1 AND m.name = ? COLLATE BINARY AND m.dropping = 0
  AND n.name = ? COLLATE BINARY AND n.dropped_snapshot IS NULL
  AND %s
  AND t.name = ? COLLATE BINARY AND t.dropped_snapshot IS NULL
  AND t.table_uuid = ? COLLATE BINARY
  AND c.parent_field_id IS NULL AND c.name = ? COLLATE BINARY AND c.end_snapshot IS NULL
LIMIT 1`, containmentClauseN),
				Args: preArgs,
			}},
		})
		if err != nil {
			if isMissingScopedSchemaError(err) {
				scopedNamespaceRefusal(w, http.StatusNotFound)
			} else {
				scopedNamespaceRefusal(w, http.StatusServiceUnavailable)
			}
			return
		}
		if len(preRes) != 1 || len(preRes[0].Rows) != 1 || len(preRes[0].Rows[0]) != 4 {
			scopedNamespaceRefusal(w, http.StatusNotFound)
			return
		}
		var ok1, ok2, ok3 bool
		observedFieldID, ok1 = preRes[0].Rows[0][0].(int64)
		observedBeginSnap, ok2 = preRes[0].Rows[0][1].(int64)
		observedType, ok3 = preRes[0].Rows[0][2].(string)
		if !ok1 || !ok2 || !ok3 {
			scopedNamespaceRefusal(w, http.StatusServiceUnavailable)
			return
		}
		if preRes[0].Rows[0][3] != nil {
			observedTypeParams, _ = preRes[0].Rows[0][3].(string)
		}
		if !isWideningScopedTypeChange(observedType, preRes[0].Rows[0][3], req.Type, req.TypeParams) {
			scopedNamespaceRefusal(w, http.StatusBadRequest)
			return
		}
	}

	nowTS := time.Now().UTC().Format(time.RFC3339Nano)
	liveArgs := make([]any, 0, 3+len(containmentArgsN))
	liveArgs = append(liveArgs, target.catalog, target.namespace)
	liveArgs = append(liveArgs, containmentArgsN...)
	liveArgs = append(liveArgs, target.table)

	stmts := []Statement{
		// 0: verify live catalog, accessible namespace, and live table (404 if absent)
		{
			SQL: fmt.Sprintf(`SELECT COUNT(*) FROM meta AS m
JOIN namespaces AS n ON 1 = 1
JOIN tables AS t ON t.namespace_id = n.id
WHERE m.id = 1 AND m.name = ? COLLATE BINARY AND m.dropping = 0
  AND n.name = ? COLLATE BINARY AND n.dropped_snapshot IS NULL
  AND %s
  AND t.name = ? COLLATE BINARY AND t.dropped_snapshot IS NULL`, containmentClauseN),
			Args:            liveArgs,
			ExpectScalarInt: int64Ptr(1),
		},
	}
	firstConflictIdx := len(stmts)
	// 1: verify table_uuid fence (409 on recreated object)
	stmts = append(stmts, Statement{
		SQL: `SELECT COUNT(*) FROM namespaces AS n JOIN tables AS t ON t.namespace_id = n.id
WHERE n.name = ? COLLATE BINARY AND n.dropped_snapshot IS NULL
  AND t.name = ? COLLATE BINARY AND t.dropped_snapshot IS NULL
  AND t.table_uuid = ? COLLATE BINARY`,
		Args:            []any{target.namespace, target.table, req.TableUUID},
		ExpectScalarInt: int64Ptr(1),
	})
	if req.BaseSnapshotID != nil {
		base := *req.BaseSnapshotID
		stmts = append(stmts, Statement{
			SQL: `SELECT COUNT(*) FROM meta AS m JOIN tables AS t ON 1 = 1
WHERE m.id = 1 AND t.table_uuid = ? COLLATE BINARY AND t.dropped_snapshot IS NULL
  AND ? >= m.earliest_snapshot_id AND ? >= t.created_snapshot AND ? <= m.next_snapshot - 1
  AND (? = m.next_snapshot - 1 OR (
        NOT EXISTS (SELECT 1 FROM columns AS c WHERE c.table_id = t.id AND c.begin_snapshot > ?)
    AND NOT EXISTS (SELECT 1 FROM columns AS c WHERE c.table_id = t.id AND c.end_snapshot IS NOT NULL AND c.end_snapshot > ?)
    AND NOT EXISTS (SELECT 1 FROM table_versions AS tv WHERE tv.table_id = t.id AND tv.begin_snapshot > ?)
    AND NOT EXISTS (SELECT 1 FROM table_versions AS tv WHERE tv.table_id = t.id AND tv.end_snapshot IS NOT NULL AND tv.end_snapshot > ?)
  ))`,
			Args:            []any{req.TableUUID, base, base, base, base, base, base, base, base},
			ExpectScalarInt: int64Ptr(1),
		})
	}

	switch req.Op {
	case "rename_table":
		if req.NewName != target.table {
			stmts = append(stmts,
				Statement{
					SQL:             `SELECT COUNT(*) FROM tables WHERE namespace = ? COLLATE BINARY AND name = ? COLLATE BINARY AND dropped_snapshot IS NULL`,
					Args:            []any{target.namespace, req.NewName},
					ExpectScalarInt: int64Ptr(0),
				},
				Statement{
					SQL:             `SELECT COUNT(*) FROM views WHERE namespace = ? COLLATE BINARY AND name = ? COLLATE BINARY AND dropped_snapshot IS NULL`,
					Args:            []any{target.namespace, req.NewName},
					ExpectScalarInt: int64Ptr(0),
				},
			)
		}
	case "add_column":
		stmts = append(stmts,
			Statement{
				SQL:             `SELECT COUNT(*) FROM tables WHERE table_uuid = ? COLLATE BINARY AND dropped_snapshot IS NULL AND schema_version = ?`,
				Args:            []any{req.TableUUID, observedSchemaVersion},
				ExpectScalarInt: int64Ptr(1),
			},
			Statement{
				SQL: `SELECT COUNT(*) FROM columns AS c JOIN tables AS t ON c.table_id = t.id
WHERE t.table_uuid = ? COLLATE BINARY AND t.dropped_snapshot IS NULL
  AND c.parent_field_id IS NULL AND c.name = ? COLLATE BINARY AND c.end_snapshot IS NULL`,
				Args:            []any{req.TableUUID, req.Column.Name},
				ExpectScalarInt: int64Ptr(0),
			},
			Statement{
				SQL:             `SELECT CASE WHEN (SELECT COUNT(*) FROM columns AS c JOIN tables AS t ON c.table_id = t.id WHERE t.table_uuid = ? COLLATE BINARY AND t.dropped_snapshot IS NULL AND c.end_snapshot IS NULL) + ? <= ? THEN 1 ELSE 0 END`,
				Args:            []any{req.TableUUID, int64(addColumnNodes), int64(scopedMutationMaxColumns)},
				ExpectScalarInt: int64Ptr(1),
			},
		)
	case "rename_column":
		stmts = append(stmts,
			Statement{
				SQL: `SELECT COUNT(*) FROM columns AS c JOIN tables AS t ON c.table_id = t.id
WHERE t.table_uuid = ? COLLATE BINARY AND t.dropped_snapshot IS NULL
  AND c.parent_field_id IS NULL AND c.name = ? COLLATE BINARY AND c.end_snapshot IS NULL`,
				Args:            []any{req.TableUUID, req.From},
				ExpectScalarInt: int64Ptr(1),
			},
			Statement{
				SQL: `SELECT COUNT(*) FROM columns AS c JOIN tables AS t ON c.table_id = t.id
WHERE t.table_uuid = ? COLLATE BINARY AND t.dropped_snapshot IS NULL
  AND c.parent_field_id IS NULL AND c.name = ? COLLATE BINARY AND c.end_snapshot IS NULL`,
				Args:            []any{req.TableUUID, req.To},
				ExpectScalarInt: int64Ptr(0),
			},
		)
	case "drop_column":
		stmts = append(stmts,
			Statement{
				SQL: `SELECT COUNT(*) FROM columns AS c JOIN tables AS t ON c.table_id = t.id
WHERE t.table_uuid = ? COLLATE BINARY AND t.dropped_snapshot IS NULL
  AND c.parent_field_id IS NULL AND c.name = ? COLLATE BINARY AND c.end_snapshot IS NULL`,
				Args:            []any{req.TableUUID, req.Name},
				ExpectScalarInt: int64Ptr(1),
			},
			Statement{
				SQL:             `SELECT CASE WHEN (SELECT COUNT(*) FROM columns AS c JOIN tables AS t ON c.table_id = t.id WHERE t.table_uuid = ? COLLATE BINARY AND t.dropped_snapshot IS NULL AND c.parent_field_id IS NULL AND c.end_snapshot IS NULL) > 1 THEN 1 ELSE 0 END`,
				Args:            []any{req.TableUUID},
				ExpectScalarInt: int64Ptr(1),
			},
		)
	case "set_column_type":
		stmts = append(stmts, Statement{
			SQL: `SELECT COUNT(*) FROM columns AS c JOIN tables AS t ON c.table_id = t.id
WHERE t.table_uuid = ? COLLATE BINARY AND t.dropped_snapshot IS NULL
  AND c.parent_field_id IS NULL AND c.name = ? COLLATE BINARY AND c.end_snapshot IS NULL
  AND c.field_id = ? AND c.begin_snapshot = ? AND c.type = ? COLLATE BINARY
  AND COALESCE(c.type_params_json, '') = ? COLLATE BINARY`,
			Args:            []any{req.TableUUID, req.Name, observedFieldID, observedBeginSnap, observedType, observedTypeParams},
			ExpectScalarInt: int64Ptr(1),
		})
	}
	lastConflictIdx := len(stmts) - 1

	// Allocate snapshot and schema_version.
	stmts = append(stmts,
		Statement{
			SQL:            `UPDATE meta SET next_snapshot = next_snapshot + 1, schema_version = schema_version + 1 WHERE id = 1 AND name = ? COLLATE BINARY AND dropping = 0`,
			Args:           []any{target.catalog},
			ExpectAffected: int64Ptr(1),
		},
		Statement{
			SQL:  `INSERT INTO snapshots(id, ts, author, message, schema_version) SELECT next_snapshot - 1, ?, NULL, ?, schema_version FROM meta WHERE id = 1`,
			Args: []any{nowTS, "alter table: " + req.Op},
		},
		Statement{
			SQL: `INSERT INTO changes(snapshot_id, kind, object_id)
SELECT m.next_snapshot - 1, 'table_altered', t.id
FROM meta AS m JOIN tables AS t ON 1 = 1
WHERE m.id = 1 AND t.table_uuid = ? COLLATE BINARY AND t.dropped_snapshot IS NULL`,
			Args: []any{req.TableUUID},
		},
	)

	finalTableName := target.table
	switch req.Op {
	case "rename_table":
		finalTableName = req.NewName
		stmts = append(stmts,
			Statement{
				SQL: `UPDATE table_versions SET end_snapshot = (SELECT next_snapshot - 1 FROM meta WHERE id = 1)
WHERE table_id = (SELECT id FROM tables WHERE table_uuid = ? COLLATE BINARY AND dropped_snapshot IS NULL)
  AND end_snapshot IS NULL`,
				Args: []any{req.TableUUID},
			},
			Statement{
				SQL: `INSERT INTO table_versions(table_id, namespace_id, namespace, name, comment, begin_snapshot)
SELECT t.id, t.namespace_id, t.namespace, ?, t.comment, m.next_snapshot - 1
FROM meta AS m JOIN tables AS t ON 1 = 1
WHERE m.id = 1 AND t.table_uuid = ? COLLATE BINARY AND t.dropped_snapshot IS NULL`,
				Args: []any{req.NewName, req.TableUUID},
			},
			Statement{
				SQL:            `UPDATE tables SET name = ?, schema_version = schema_version + 1 WHERE table_uuid = ? COLLATE BINARY AND dropped_snapshot IS NULL`,
				Args:           []any{req.NewName, req.TableUUID},
				ExpectAffected: int64Ptr(1),
			},
		)
	case "add_column":
		flatAdd, _ := flattenScopedColumns([]createTableColumnReq{*req.Column}, 0)
		count := int64(len(flatAdd))
		stmts = append(stmts,
			Statement{
				SQL:            `UPDATE tables SET next_field_id = next_field_id + ?, schema_version = schema_version + 1 WHERE table_uuid = ? COLLATE BINARY AND dropped_snapshot IS NULL`,
				Args:           []any{count, req.TableUUID},
				ExpectAffected: int64Ptr(1),
			},
		)
		for _, col := range flatAdd {
			fieldDelta := count - col.offset
			if col.parentOffset < 0 {
				stmts = append(stmts, Statement{
					SQL: `INSERT INTO columns(table_id, field_id, parent_field_id, ordinal, name, type, type_params_json, nullable, comment, begin_snapshot)
SELECT t.id, t.next_field_id - ?, NULL,
       COALESCE((SELECT MAX(ordinal) + 1 FROM columns WHERE table_id = t.id AND parent_field_id IS NULL AND end_snapshot IS NULL), 0),
       ?, ?, ?, ?, ?, m.next_snapshot - 1
FROM meta AS m JOIN tables AS t ON 1 = 1
WHERE m.id = 1 AND t.table_uuid = ? COLLATE BINARY AND t.dropped_snapshot IS NULL`,
					Args: []any{fieldDelta, col.name, col.colType, col.typeParamsArg, col.nullableInt, col.commentArg, req.TableUUID},
				})
			} else {
				parentDelta := count - col.parentOffset
				stmts = append(stmts, Statement{
					SQL: `INSERT INTO columns(table_id, field_id, parent_field_id, ordinal, name, type, type_params_json, nullable, comment, begin_snapshot)
SELECT t.id, t.next_field_id - ?, t.next_field_id - ?, ?, ?, ?, ?, ?, ?, m.next_snapshot - 1
FROM meta AS m JOIN tables AS t ON 1 = 1
WHERE m.id = 1 AND t.table_uuid = ? COLLATE BINARY AND t.dropped_snapshot IS NULL`,
					Args: []any{fieldDelta, parentDelta, col.ordinal, col.name, col.colType, col.typeParamsArg, col.nullableInt, col.commentArg, req.TableUUID},
				})
			}
		}
	case "rename_column":
		stmts = append(stmts,
			Statement{
				SQL: `INSERT INTO columns(table_id, field_id, parent_field_id, ordinal, name, type, type_params_json, nullable, comment, begin_snapshot)
SELECT c.table_id, c.field_id, c.parent_field_id, c.ordinal, ?, c.type, c.type_params_json, c.nullable, c.comment, m.next_snapshot - 1
FROM meta AS m JOIN tables AS t ON 1 = 1 JOIN columns AS c ON c.table_id = t.id
WHERE m.id = 1 AND t.table_uuid = ? COLLATE BINARY AND t.dropped_snapshot IS NULL
  AND c.parent_field_id IS NULL AND c.name = ? COLLATE BINARY AND c.end_snapshot IS NULL`,
				Args: []any{req.To, req.TableUUID, req.From},
			},
			Statement{
				SQL: `UPDATE columns SET end_snapshot = (SELECT next_snapshot - 1 FROM meta WHERE id = 1)
WHERE table_id = (SELECT id FROM tables WHERE table_uuid = ? COLLATE BINARY AND dropped_snapshot IS NULL)
  AND parent_field_id IS NULL AND name = ? COLLATE BINARY AND end_snapshot IS NULL
  AND begin_snapshot < (SELECT next_snapshot - 1 FROM meta WHERE id = 1)`,
				Args:           []any{req.TableUUID, req.From},
				ExpectAffected: int64Ptr(1),
			},
			Statement{
				SQL:            `UPDATE tables SET schema_version = schema_version + 1 WHERE table_uuid = ? COLLATE BINARY AND dropped_snapshot IS NULL`,
				Args:           []any{req.TableUUID},
				ExpectAffected: int64Ptr(1),
			},
		)
	case "drop_column":
		stmts = append(stmts,
			Statement{
				SQL: `WITH RECURSIVE subtree(field_id) AS (
  SELECT c.field_id FROM columns AS c JOIN tables AS t ON c.table_id = t.id
  WHERE t.table_uuid = ? COLLATE BINARY AND t.dropped_snapshot IS NULL
    AND c.parent_field_id IS NULL AND c.name = ? COLLATE BINARY AND c.end_snapshot IS NULL
  UNION ALL
  SELECT c.field_id FROM columns AS c JOIN tables AS t ON c.table_id = t.id JOIN subtree AS s ON c.parent_field_id = s.field_id
  WHERE t.table_uuid = ? COLLATE BINARY AND t.dropped_snapshot IS NULL
    AND c.end_snapshot IS NULL
)
UPDATE columns SET end_snapshot = (SELECT next_snapshot - 1 FROM meta WHERE id = 1)
WHERE table_id = (SELECT id FROM tables WHERE table_uuid = ? COLLATE BINARY AND dropped_snapshot IS NULL)
  AND end_snapshot IS NULL
  AND field_id IN (SELECT field_id FROM subtree)`,
				Args: []any{req.TableUUID, req.Name, req.TableUUID, req.TableUUID},
			},
			Statement{
				SQL:            `UPDATE tables SET schema_version = schema_version + 1 WHERE table_uuid = ? COLLATE BINARY AND dropped_snapshot IS NULL`,
				Args:           []any{req.TableUUID},
				ExpectAffected: int64Ptr(1),
			},
		)
	case "set_column_type":
		var typeParamsArg any
		if trimmed := bytes.TrimSpace(req.TypeParams); len(trimmed) > 0 && string(trimmed) != "null" {
			typeParamsArg = string(trimmed)
		}
		stmts = append(stmts,
			Statement{
				SQL: `INSERT INTO columns(table_id, field_id, parent_field_id, ordinal, name, type, type_params_json, nullable, comment, begin_snapshot)
SELECT c.table_id, c.field_id, c.parent_field_id, c.ordinal, c.name, ?, ?, c.nullable, c.comment, m.next_snapshot - 1
FROM meta AS m JOIN tables AS t ON 1 = 1 JOIN columns AS c ON c.table_id = t.id
WHERE m.id = 1 AND t.table_uuid = ? COLLATE BINARY AND t.dropped_snapshot IS NULL
  AND c.parent_field_id IS NULL AND c.name = ? COLLATE BINARY AND c.end_snapshot IS NULL`,
				Args: []any{req.Type, typeParamsArg, req.TableUUID, req.Name},
			},
			Statement{
				SQL: `UPDATE columns SET end_snapshot = (SELECT next_snapshot - 1 FROM meta WHERE id = 1)
WHERE table_id = (SELECT id FROM tables WHERE table_uuid = ? COLLATE BINARY AND dropped_snapshot IS NULL)
  AND parent_field_id IS NULL AND name = ? COLLATE BINARY AND end_snapshot IS NULL
  AND begin_snapshot < (SELECT next_snapshot - 1 FROM meta WHERE id = 1)`,
				Args:           []any{req.TableUUID, req.Name},
				ExpectAffected: int64Ptr(1),
			},
			Statement{
				SQL:            `UPDATE tables SET schema_version = schema_version + 1 WHERE table_uuid = ? COLLATE BINARY AND dropped_snapshot IS NULL`,
				Args:           []any{req.TableUUID},
				ExpectAffected: int64Ptr(1),
			},
		)
	}

	readbackMetaIdx := len(stmts)
	stmts = append(stmts,
		Statement{
			SQL: `SELECT m.next_snapshot - 1, n.id, n.name, n.contained_field, n.contained_value,
       t.id, t.table_uuid, t.name
FROM meta AS m
JOIN tables AS t ON 1 = 1
JOIN namespaces AS n ON n.id = t.namespace_id
WHERE m.id = 1 AND t.table_uuid = ? COLLATE BINARY AND t.dropped_snapshot IS NULL`,
			Args: []any{req.TableUUID},
		},
		Statement{
			SQL: `SELECT c.field_id, c.parent_field_id, c.ordinal, c.name, c.type,
       c.type_params_json, c.nullable, c.comment
FROM columns AS c
JOIN tables AS t ON c.table_id = t.id
WHERE t.table_uuid = ? COLLATE BINARY AND t.dropped_snapshot IS NULL
  AND c.end_snapshot IS NULL
ORDER BY c.parent_field_id IS NOT NULL, c.parent_field_id, c.ordinal, c.field_id`,
			Args: []any{req.TableUUID},
		},
	)

	results, _, err := t.SubmitTxCtx(r.Context(), TxRequest{
		Client: scopedMutationClient,
		TxID:   "tbl-alter-" + uuid.NewString(),
		Stmts:  stmts,
	})
	if err != nil {
		var expErr *ExpectFailedError
		if errors.As(err, &expErr) {
			if expErr.Index >= firstConflictIdx && expErr.Index <= lastConflictIdx {
				scopedNamespaceRefusal(w, http.StatusConflict)
				return
			}
			scopedNamespaceRefusal(w, http.StatusNotFound)
			return
		}
		if isMissingScopedSchemaError(err) {
			scopedNamespaceRefusal(w, http.StatusNotFound)
		} else {
			scopedNamespaceRefusal(w, http.StatusServiceUnavailable)
		}
		return
	}
	if len(results) <= readbackMetaIdx+1 || len(results[readbackMetaIdx].Rows) != 1 || len(results[readbackMetaIdx].Rows[0]) != 8 {
		scopedNamespaceRefusal(w, http.StatusServiceUnavailable)
		return
	}
	metaRow := results[readbackMetaIdx].Rows[0]
	snapID, ok1 := metaRow[0].(int64)
	nsID, ok2 := metaRow[1].(int64)
	nsName, ok3 := metaRow[2].(string)
	containment, containmentOK := rsa.decodeNamespaceContainment(metaRow[3], metaRow[4])
	tableID, ok4 := metaRow[5].(int64)
	tableUUID, ok5 := metaRow[6].(string)
	tableName, ok6 := metaRow[7].(string)
	columns, colsOK := assembleScopedColumns(results[readbackMetaIdx+1].Rows)
	if !ok1 || !ok2 || !ok3 || !containmentOK || !ok4 || !ok5 || !ok6 || !colsOK || tableName != finalTableName {
		scopedNamespaceRefusal(w, http.StatusServiceUnavailable)
		return
	}
	scopedMetadataReply(w, http.StatusOK, scopedTableDTO{
		NamespaceID:    nsID,
		Namespace:      nsName,
		Containment:    containment,
		TableID:        tableID,
		TableUUID:      tableUUID,
		Name:           tableName,
		ReadSnapshotID: snapID,
		Columns:        columns,
	}, scopedTableResponseLimit)
}

func (s *Server) truncateScopedTable(w http.ResponseWriter, r *http.Request, target scopedMetadataTarget, rsa *readSessionAuthority, t *Tenant, getManifest func(context.Context) (*Manifest, error)) {
	if !rsa.writable {
		scopedNamespaceRefusal(w, http.StatusForbidden)
		return
	}
	containmentClauseN, containmentArgsN, ok := rsa.containmentSQL("n")
	if !ok {
		scopedNamespaceRefusal(w, http.StatusNotFound)
		return
	}
	if s.auth.readSession.isReadOnlyNamespace(target.namespace) {
		scopedNamespaceRefusal(w, http.StatusForbidden)
		return
	}
	var req truncateTableReq
	if !decodeScopedJSONBody(w, r, &req) || !isCanonicalLowerUUID(req.TableUUID) {
		scopedNamespaceRefusal(w, http.StatusBadRequest)
		return
	}
	if status := s.scopedNamespaceOwned(r.Context(), target.tenant, t, getManifest); status != 0 {
		scopedNamespaceRefusal(w, status)
		return
	}
	nowTS := time.Now().UTC().Format(time.RFC3339Nano)
	liveArgs := make([]any, 0, 3+len(containmentArgsN))
	liveArgs = append(liveArgs, target.catalog, target.namespace)
	liveArgs = append(liveArgs, containmentArgsN...)
	liveArgs = append(liveArgs, target.table)

	results, _, err := t.SubmitTxCtx(r.Context(), TxRequest{
		Client: scopedMutationClient,
		TxID:   "tbl-truncate-" + uuid.NewString(),
		Stmts: []Statement{
			// 0: verify live catalog, accessible namespace, and live table
			{
				SQL: fmt.Sprintf(`SELECT COUNT(*) FROM meta AS m
JOIN namespaces AS n ON 1 = 1
JOIN tables AS t ON t.namespace_id = n.id
WHERE m.id = 1 AND m.name = ? COLLATE BINARY AND m.dropping = 0
  AND n.name = ? COLLATE BINARY AND n.dropped_snapshot IS NULL
  AND %s
  AND t.name = ? COLLATE BINARY AND t.dropped_snapshot IS NULL`, containmentClauseN),
				Args:            liveArgs,
				ExpectScalarInt: int64Ptr(1),
			},
			// 1: verify table_uuid fence
			{
				SQL: `SELECT COUNT(*) FROM namespaces AS n JOIN tables AS t ON t.namespace_id = n.id
WHERE n.name = ? COLLATE BINARY AND n.dropped_snapshot IS NULL
  AND t.name = ? COLLATE BINARY AND t.dropped_snapshot IS NULL
  AND t.table_uuid = ? COLLATE BINARY`,
				Args:            []any{target.namespace, target.table, req.TableUUID},
				ExpectScalarInt: int64Ptr(1),
			},
			// 2: allocate snapshot
			{
				SQL:            `UPDATE meta SET next_snapshot = next_snapshot + 1, schema_version = schema_version + 1 WHERE id = 1 AND name = ? COLLATE BINARY AND dropping = 0`,
				Args:           []any{target.catalog},
				ExpectAffected: int64Ptr(1),
			},
			// 3: snapshot row
			{
				SQL:  `INSERT INTO snapshots(id, ts, author, message, schema_version) SELECT next_snapshot - 1, ?, NULL, 'truncate table', schema_version FROM meta WHERE id = 1`,
				Args: []any{nowTS},
			},
			// 4: end live data files
			{
				SQL: `UPDATE files SET end_snapshot = (SELECT next_snapshot - 1 FROM meta WHERE id = 1)
WHERE table_id = (SELECT id FROM tables WHERE table_uuid = ? COLLATE BINARY AND dropped_snapshot IS NULL)
  AND end_snapshot IS NULL`,
				Args: []any{req.TableUUID},
			},
			// 5: end live deletion vectors
			{
				SQL: `UPDATE dvs SET end_snapshot = (SELECT next_snapshot - 1 FROM meta WHERE id = 1)
WHERE table_id = (SELECT id FROM tables WHERE table_uuid = ? COLLATE BINARY AND dropped_snapshot IS NULL)
  AND end_snapshot IS NULL`,
				Args: []any{req.TableUUID},
			},
			// 6: reset table_totals
			{
				SQL: `UPDATE table_totals SET record_count = 0, file_count = 0, file_size_bytes = 0
WHERE table_id = (SELECT id FROM tables WHERE table_uuid = ? COLLATE BINARY AND dropped_snapshot IS NULL)`,
				Args: []any{req.TableUUID},
			},
			// 7: record table_altered change
			{
				SQL: `INSERT INTO changes(snapshot_id, kind, object_id)
SELECT m.next_snapshot - 1, 'table_altered', t.id
FROM meta AS m JOIN tables AS t ON 1 = 1
WHERE m.id = 1 AND t.table_uuid = ? COLLATE BINARY AND t.dropped_snapshot IS NULL`,
				Args: []any{req.TableUUID},
			},
			// 8: record table_deleted_from change
			{
				SQL: `INSERT INTO changes(snapshot_id, kind, object_id)
SELECT m.next_snapshot - 1, 'table_deleted_from', t.id
FROM meta AS m JOIN tables AS t ON 1 = 1
WHERE m.id = 1 AND t.table_uuid = ? COLLATE BINARY AND t.dropped_snapshot IS NULL`,
				Args: []any{req.TableUUID},
			},
			// 9: readback snapshot
			{
				SQL: `SELECT next_snapshot - 1 FROM meta WHERE id = 1`,
			},
		},
	})
	if err != nil {
		var expErr *ExpectFailedError
		if errors.As(err, &expErr) {
			if expErr.Index == 1 {
				scopedNamespaceRefusal(w, http.StatusConflict)
				return
			}
			scopedNamespaceRefusal(w, http.StatusNotFound)
			return
		}
		if isMissingScopedSchemaError(err) {
			scopedNamespaceRefusal(w, http.StatusNotFound)
		} else {
			scopedNamespaceRefusal(w, http.StatusServiceUnavailable)
		}
		return
	}
	if len(results) != 10 || len(results[9].Rows) != 1 || len(results[9].Rows[0]) != 1 {
		scopedNamespaceRefusal(w, http.StatusServiceUnavailable)
		return
	}
	snap, ok := results[9].Rows[0][0].(int64)
	if !ok {
		scopedNamespaceRefusal(w, http.StatusServiceUnavailable)
		return
	}
	scopedNamespaceReply(w, http.StatusOK, truncateTableResp{
		SnapshotID: snap,
		TableUUID:  req.TableUUID,
	})
}
