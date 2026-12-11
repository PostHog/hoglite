package hoglite

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"time"

	"github.com/google/uuid"
)

const (
	scopedViewMaxDialectBytes = 64
	scopedViewMaxSQLBytes     = 128 << 10
)

type scopedViewsDTO struct {
	NamespaceID int64               `json:"namespace_id"`
	Namespace   string              `json:"namespace"`
	Views       []scopedViewItemDTO `json:"views"`
	NextAfter   string              `json:"next_after,omitempty"`
}

type scopedViewItemDTO struct {
	ViewID    int64  `json:"view_id"`
	ViewUUID  string `json:"view_uuid"`
	Namespace string `json:"namespace"`
	Name      string `json:"name"`
	Dialect   string `json:"dialect"`
	SQL       string `json:"sql"`
}

type createViewReq struct {
	Name    string `json:"name"`
	Dialect string `json:"dialect"`
	SQL     string `json:"sql"`
	Replace bool   `json:"replace,omitempty"`
}

type dropViewResp struct {
	DroppedSnapshot int64  `json:"dropped_snapshot"`
	ViewUUID        string `json:"view_uuid"`
}

type renameViewReq struct {
	NewName string `json:"new_name"`
}

func (s *Server) readScopedViews(w http.ResponseWriter, r *http.Request, target scopedMetadataTarget, rsa *readSessionAuthority, t *Tenant, getManifest func(context.Context) (*Manifest, error)) {
	containmentClause, containmentArgs, ok := rsa.containmentSQL("n")
	if !ok {
		scopedNamespaceRefusal(w, http.StatusNotFound)
		return
	}
	if status := s.scopedNamespaceOwned(r.Context(), target.tenant, t, getManifest); status != 0 {
		scopedNamespaceRefusal(w, status)
		return
	}
	nsArgs := make([]any, 0, 2+len(containmentArgs))
	nsArgs = append(nsArgs, target.catalog, target.namespace)
	nsArgs = append(nsArgs, containmentArgs...)
	listArgs := make([]any, 0, len(nsArgs)+2)
	listArgs = append(listArgs, nsArgs...)
	listArgs = append(listArgs, target.after, int64(scopedListMaxItems+1))
	results, _, err := t.SubmitTxCtx(r.Context(), TxRequest{
		Stmts: []Statement{
			{
				SQL: fmt.Sprintf(`SELECT n.id, n.name FROM meta AS m JOIN namespaces AS n ON 1 = 1
WHERE m.id = 1 AND m.name = ? COLLATE BINARY AND m.dropping = 0
  AND n.name = ? COLLATE BINARY AND n.dropped_snapshot IS NULL
  AND %s
LIMIT 2`, containmentClause),
				Args: nsArgs,
			},
			{
				SQL: fmt.Sprintf(`SELECT v.id, v.view_uuid, v.namespace, v.name, v.dialect, v.sql_text
FROM meta AS m
JOIN namespaces AS n ON 1 = 1
JOIN views AS v ON v.namespace_id = n.id
WHERE m.id = 1 AND m.name = ? COLLATE BINARY AND m.dropping = 0
  AND n.name = ? COLLATE BINARY AND n.dropped_snapshot IS NULL
  AND %s
  AND v.dropped_snapshot IS NULL
  AND v.name > ? COLLATE BINARY
ORDER BY v.name COLLATE BINARY ASC
LIMIT ?`, containmentClause),
				Args: listArgs,
			},
		},
	})
	if status := s.scopedNamespaceOwned(r.Context(), target.tenant, t, getManifest); status != 0 {
		scopedNamespaceRefusal(w, status)
		return
	}
	if err != nil {
		if isMissingScopedSchemaError(err) {
			scopedNamespaceRefusal(w, http.StatusNotFound)
		} else {
			scopedNamespaceRefusal(w, http.StatusServiceUnavailable)
		}
		return
	}
	if len(results) != 2 {
		scopedNamespaceRefusal(w, http.StatusServiceUnavailable)
		return
	}
	if len(results[0].Rows) == 0 {
		scopedNamespaceRefusal(w, http.StatusNotFound)
		return
	}
	if len(results[0].Rows) != 1 || len(results[0].Rows[0]) != 2 {
		scopedNamespaceRefusal(w, http.StatusServiceUnavailable)
		return
	}
	nsID, ok1 := results[0].Rows[0][0].(int64)
	nsName, ok2 := results[0].Rows[0][1].(string)
	if !ok1 || !ok2 || nsID <= 0 || nsName != target.namespace {
		scopedNamespaceRefusal(w, http.StatusServiceUnavailable)
		return
	}
	rows := results[1].Rows
	hasMore := len(rows) > scopedListMaxItems
	if hasMore {
		rows = rows[:scopedListMaxItems]
	}
	views := make([]scopedViewItemDTO, 0, len(rows))
	for _, row := range rows {
		if len(row) != 6 {
			scopedNamespaceRefusal(w, http.StatusServiceUnavailable)
			return
		}
		vID, okA := row[0].(int64)
		vUUID, okB := row[1].(string)
		vNS, okC := row[2].(string)
		vName, okD := row[3].(string)
		vDialect, okE := row[4].(string)
		vSQL, okF := row[5].(string)
		if !okA || !okB || !okC || !okD || !okE || !okF || vID <= 0 || !isCanonicalLowerUUID(vUUID) {
			scopedNamespaceRefusal(w, http.StatusServiceUnavailable)
			return
		}
		views = append(views, scopedViewItemDTO{
			ViewID:    vID,
			ViewUUID:  vUUID,
			Namespace: vNS,
			Name:      vName,
			Dialect:   vDialect,
			SQL:       vSQL,
		})
	}
	// Trim page so serialized response stays within scopedListResponseLimit.
	resp := scopedViewsDTO{
		NamespaceID: nsID,
		Namespace:   nsName,
		Views:       views,
	}
	if hasMore && len(views) > 0 {
		resp.NextAfter = views[len(views)-1].Name
	}
	for len(resp.Views) > 0 {
		raw, err := json.Marshal(resp)
		if err == nil && len(raw) <= scopedListResponseLimit {
			break
		}
		resp.Views = resp.Views[:len(resp.Views)-1]
		if len(resp.Views) > 0 {
			resp.NextAfter = resp.Views[len(resp.Views)-1].Name
		} else {
			scopedNamespaceRefusal(w, http.StatusServiceUnavailable)
			return
		}
	}
	scopedMetadataReply(w, http.StatusOK, resp, scopedListResponseLimit)
}

func (s *Server) readScopedView(w http.ResponseWriter, r *http.Request, target scopedMetadataTarget, rsa *readSessionAuthority, t *Tenant, getManifest func(context.Context) (*Manifest, error)) {
	containmentClause, containmentArgs, ok := rsa.containmentSQL("n")
	if !ok {
		scopedNamespaceRefusal(w, http.StatusNotFound)
		return
	}
	if status := s.scopedNamespaceOwned(r.Context(), target.tenant, t, getManifest); status != 0 {
		scopedNamespaceRefusal(w, status)
		return
	}
	args := make([]any, 0, 3+len(containmentArgs))
	args = append(args, target.catalog, target.namespace)
	args = append(args, containmentArgs...)
	args = append(args, target.table)
	results, _, err := t.SubmitTxCtx(r.Context(), TxRequest{
		Stmts: []Statement{{
			SQL: fmt.Sprintf(`SELECT v.id, v.view_uuid, v.namespace, v.name, v.dialect, v.sql_text
FROM meta AS m
JOIN namespaces AS n ON 1 = 1
JOIN views AS v ON v.namespace_id = n.id
WHERE m.id = 1 AND m.name = ? COLLATE BINARY AND m.dropping = 0
  AND n.name = ? COLLATE BINARY AND n.dropped_snapshot IS NULL
  AND %s
  AND v.name = ? COLLATE BINARY AND v.dropped_snapshot IS NULL
LIMIT 2`, containmentClause),
			Args: args,
		}},
	})
	if status := s.scopedNamespaceOwned(r.Context(), target.tenant, t, getManifest); status != 0 {
		scopedNamespaceRefusal(w, status)
		return
	}
	if err != nil {
		if isMissingScopedSchemaError(err) {
			scopedNamespaceRefusal(w, http.StatusNotFound)
		} else {
			scopedNamespaceRefusal(w, http.StatusServiceUnavailable)
		}
		return
	}
	if len(results) != 1 || len(results[0].Rows) == 0 {
		scopedNamespaceRefusal(w, http.StatusNotFound)
		return
	}
	if len(results[0].Rows) != 1 || len(results[0].Rows[0]) != 6 {
		scopedNamespaceRefusal(w, http.StatusServiceUnavailable)
		return
	}
	row := results[0].Rows[0]
	vID, ok1 := row[0].(int64)
	vUUID, ok2 := row[1].(string)
	vNS, ok3 := row[2].(string)
	vName, ok4 := row[3].(string)
	vDialect, ok5 := row[4].(string)
	vSQL, ok6 := row[5].(string)
	if !ok1 || !ok2 || !ok3 || !ok4 || !ok5 || !ok6 || vID <= 0 || !isCanonicalLowerUUID(vUUID) {
		scopedNamespaceRefusal(w, http.StatusServiceUnavailable)
		return
	}
	scopedMetadataReply(w, http.StatusOK, scopedViewItemDTO{
		ViewID:    vID,
		ViewUUID:  vUUID,
		Namespace: vNS,
		Name:      vName,
		Dialect:   vDialect,
		SQL:       vSQL,
	}, scopedTableResponseLimit)
}

func (s *Server) createScopedView(w http.ResponseWriter, r *http.Request, target scopedMetadataTarget, rsa *readSessionAuthority, t *Tenant, getManifest func(context.Context) (*Manifest, error)) {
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
	var req createViewReq
	if !decodeScopedJSONBody(w, r, &req) || !scopedIdentifierRe.MatchString(req.Name) ||
		strings.TrimSpace(req.Dialect) == "" || len(req.Dialect) > scopedViewMaxDialectBytes ||
		strings.TrimSpace(req.SQL) == "" || len(req.SQL) > scopedViewMaxSQLBytes {
		scopedNamespaceRefusal(w, http.StatusBadRequest)
		return
	}
	if status := s.scopedNamespaceOwned(r.Context(), target.tenant, t, getManifest); status != 0 {
		scopedNamespaceRefusal(w, status)
		return
	}
	viewUUID := uuid.NewString()
	nowTS := time.Now().UTC().Format(time.RFC3339Nano)
	liveArgs := make([]any, 0, 2+len(containmentArgsN))
	liveArgs = append(liveArgs, target.catalog, target.namespace)
	liveArgs = append(liveArgs, containmentArgsN...)

	stmts := []Statement{
		// 0: catalog live + accessible namespace
		{
			SQL: fmt.Sprintf(`SELECT COUNT(*) FROM meta AS m JOIN namespaces AS n ON 1 = 1
WHERE m.id = 1 AND m.name = ? COLLATE BINARY AND m.dropping = 0
  AND n.name = ? COLLATE BINARY AND n.dropped_snapshot IS NULL
  AND %s`, containmentClauseN),
			Args:            liveArgs,
			ExpectScalarInt: int64Ptr(1),
		},
		// 1: never collide with a live table in the same namespace
		{
			SQL:             `SELECT COUNT(*) FROM tables WHERE namespace = ? COLLATE BINARY AND name = ? COLLATE BINARY AND dropped_snapshot IS NULL`,
			Args:            []any{target.namespace, req.Name},
			ExpectScalarInt: int64Ptr(0),
		},
	}
	lastConflictIdx := 1
	if !req.Replace {
		stmts = append(stmts, Statement{
			SQL:             `SELECT COUNT(*) FROM views WHERE namespace = ? COLLATE BINARY AND name = ? COLLATE BINARY AND dropped_snapshot IS NULL`,
			Args:            []any{target.namespace, req.Name},
			ExpectScalarInt: int64Ptr(0),
		})
		lastConflictIdx = 2
	}
	stmts = append(stmts,
		Statement{
			SQL:            `UPDATE meta SET next_snapshot = next_snapshot + 1, schema_version = schema_version + 1, next_view_id = next_view_id + 1 WHERE id = 1 AND name = ? COLLATE BINARY AND dropping = 0`,
			Args:           []any{target.catalog},
			ExpectAffected: int64Ptr(1),
		},
		Statement{
			SQL:  `INSERT INTO snapshots(id, ts, author, message, schema_version) SELECT next_snapshot - 1, ?, NULL, ?, schema_version FROM meta WHERE id = 1`,
			Args: []any{nowTS, map[bool]string{true: "replace view", false: "create view"}[req.Replace]},
		},
	)
	if req.Replace {
		stmts = append(stmts,
			Statement{
				SQL: `INSERT INTO changes(snapshot_id, kind, object_id)
SELECT m.next_snapshot - 1, 'view_dropped', v.id
FROM meta AS m JOIN views AS v ON 1 = 1
WHERE m.id = 1 AND v.namespace = ? COLLATE BINARY AND v.name = ? COLLATE BINARY AND v.dropped_snapshot IS NULL`,
				Args: []any{target.namespace, req.Name},
			},
			Statement{
				SQL: `UPDATE views SET dropped_snapshot = (SELECT next_snapshot - 1 FROM meta WHERE id = 1)
WHERE namespace = ? COLLATE BINARY AND name = ? COLLATE BINARY AND dropped_snapshot IS NULL`,
				Args: []any{target.namespace, req.Name},
			},
		)
	}
	stmts = append(stmts,
		Statement{
			SQL: `INSERT INTO views(id, namespace_id, namespace, name, view_uuid, dialect, sql_text, created_snapshot)
SELECT m.next_view_id - 1, n.id, n.name, ?, ?, ?, ?, m.next_snapshot - 1
FROM meta AS m JOIN namespaces AS n ON 1 = 1
WHERE m.id = 1 AND n.name = ? COLLATE BINARY AND n.dropped_snapshot IS NULL`,
			Args: []any{req.Name, viewUUID, req.Dialect, req.SQL, target.namespace},
		},
		Statement{
			SQL: `INSERT INTO changes(snapshot_id, kind, object_id) SELECT next_snapshot - 1, 'view_created', next_view_id - 1 FROM meta WHERE id = 1`,
		},
	)
	readbackIdx := len(stmts)
	stmts = append(stmts, Statement{
		SQL: `SELECT next_view_id - 1 FROM meta WHERE id = 1`,
	})

	results, _, err := t.SubmitTxCtx(r.Context(), TxRequest{
		Client: scopedMutationClient,
		TxID:   "view-create-" + uuid.NewString(),
		Stmts:  stmts,
	})
	if err != nil {
		var expErr *ExpectFailedError
		if errors.As(err, &expErr) {
			if expErr.Index >= 1 && expErr.Index <= lastConflictIdx {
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
	if len(results) <= readbackIdx || len(results[readbackIdx].Rows) != 1 || len(results[readbackIdx].Rows[0]) != 1 {
		scopedNamespaceRefusal(w, http.StatusServiceUnavailable)
		return
	}
	viewID, ok := results[readbackIdx].Rows[0][0].(int64)
	if !ok {
		scopedNamespaceRefusal(w, http.StatusServiceUnavailable)
		return
	}
	scopedMetadataReply(w, http.StatusCreated, scopedViewItemDTO{
		ViewID:    viewID,
		ViewUUID:  viewUUID,
		Namespace: target.namespace,
		Name:      req.Name,
		Dialect:   req.Dialect,
		SQL:       req.SQL,
	}, scopedTableResponseLimit)
}

func (s *Server) dropScopedView(w http.ResponseWriter, r *http.Request, target scopedMetadataTarget, rsa *readSessionAuthority, t *Tenant, getManifest func(context.Context) (*Manifest, error)) {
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
		TxID:   "view-drop-" + uuid.NewString(),
		Stmts: []Statement{
			// 0: verify live catalog, accessible namespace, and live view
			{
				SQL: fmt.Sprintf(`SELECT COUNT(*) FROM meta AS m
JOIN namespaces AS n ON 1 = 1
JOIN views AS v ON v.namespace_id = n.id
WHERE m.id = 1 AND m.name = ? COLLATE BINARY AND m.dropping = 0
  AND n.name = ? COLLATE BINARY AND n.dropped_snapshot IS NULL
  AND %s
  AND v.name = ? COLLATE BINARY AND v.dropped_snapshot IS NULL`, containmentClauseN),
				Args:            liveArgs,
				ExpectScalarInt: int64Ptr(1),
			},
			// 1: optional view_uuid fence
			{
				SQL: `SELECT COUNT(*) FROM namespaces AS n JOIN views AS v ON v.namespace_id = n.id
WHERE n.name = ? COLLATE BINARY AND n.dropped_snapshot IS NULL
  AND v.name = ? COLLATE BINARY AND v.dropped_snapshot IS NULL
  AND (? = '' OR v.view_uuid = ? COLLATE BINARY)`,
				Args:            []any{target.namespace, target.table, target.tableUUID, target.tableUUID},
				ExpectScalarInt: int64Ptr(1),
			},
			// 2: read view_uuid
			{
				SQL: `SELECT v.view_uuid FROM namespaces AS n JOIN views AS v ON v.namespace_id = n.id
WHERE n.name = ? COLLATE BINARY AND n.dropped_snapshot IS NULL
  AND v.name = ? COLLATE BINARY AND v.dropped_snapshot IS NULL LIMIT 1`,
				Args: []any{target.namespace, target.table},
			},
			// 3: allocate snapshot
			{
				SQL:            `UPDATE meta SET next_snapshot = next_snapshot + 1, schema_version = schema_version + 1 WHERE id = 1 AND name = ? COLLATE BINARY AND dropping = 0`,
				Args:           []any{target.catalog},
				ExpectAffected: int64Ptr(1),
			},
			// 4: snapshot row
			{
				SQL:  `INSERT INTO snapshots(id, ts, author, message, schema_version) SELECT next_snapshot - 1, ?, NULL, 'drop view', schema_version FROM meta WHERE id = 1`,
				Args: []any{nowTS},
			},
			// 5: change row
			{
				SQL: `INSERT INTO changes(snapshot_id, kind, object_id)
SELECT m.next_snapshot - 1, 'view_dropped', v.id
FROM meta AS m JOIN namespaces AS n ON 1 = 1 JOIN views AS v ON v.namespace_id = n.id
WHERE m.id = 1 AND n.name = ? COLLATE BINARY AND n.dropped_snapshot IS NULL
  AND v.name = ? COLLATE BINARY AND v.dropped_snapshot IS NULL`,
				Args: []any{target.namespace, target.table},
			},
			// 6: mark view dropped
			{
				SQL: `UPDATE views SET dropped_snapshot = (SELECT next_snapshot - 1 FROM meta WHERE id = 1)
WHERE namespace = ? COLLATE BINARY AND name = ? COLLATE BINARY AND dropped_snapshot IS NULL`,
				Args:           []any{target.namespace, target.table},
				ExpectAffected: int64Ptr(1),
			},
			// 7: readback snapshot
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
	if len(results) != 8 || len(results[2].Rows) != 1 || len(results[7].Rows) != 1 {
		scopedNamespaceRefusal(w, http.StatusServiceUnavailable)
		return
	}
	viewUUID, ok1 := results[2].Rows[0][0].(string)
	snap, ok2 := results[7].Rows[0][0].(int64)
	if !ok1 || !ok2 {
		scopedNamespaceRefusal(w, http.StatusServiceUnavailable)
		return
	}
	scopedNamespaceReply(w, http.StatusOK, dropViewResp{
		DroppedSnapshot: snap,
		ViewUUID:        viewUUID,
	})
}

func (s *Server) renameScopedView(w http.ResponseWriter, r *http.Request, target scopedMetadataTarget, rsa *readSessionAuthority, t *Tenant, getManifest func(context.Context) (*Manifest, error)) {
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
	var req renameViewReq
	if !decodeScopedJSONBody(w, r, &req) || !scopedIdentifierRe.MatchString(req.NewName) {
		scopedNamespaceRefusal(w, http.StatusBadRequest)
		return
	}
	if status := s.scopedNamespaceOwned(r.Context(), target.tenant, t, getManifest); status != 0 {
		scopedNamespaceRefusal(w, status)
		return
	}
	if req.NewName == target.table {
		s.readScopedView(w, r, target, rsa, t, getManifest)
		return
	}
	newViewUUID := uuid.NewString()
	nowTS := time.Now().UTC().Format(time.RFC3339Nano)
	liveArgs := make([]any, 0, 3+len(containmentArgsN))
	liveArgs = append(liveArgs, target.catalog, target.namespace)
	liveArgs = append(liveArgs, containmentArgsN...)
	liveArgs = append(liveArgs, target.table)

	results, _, err := t.SubmitTxCtx(r.Context(), TxRequest{
		Client: scopedMutationClient,
		TxID:   "view-rename-" + uuid.NewString(),
		Stmts: []Statement{
			// 0: source view live
			{
				SQL: fmt.Sprintf(`SELECT COUNT(*) FROM meta AS m
JOIN namespaces AS n ON 1 = 1
JOIN views AS v ON v.namespace_id = n.id
WHERE m.id = 1 AND m.name = ? COLLATE BINARY AND m.dropping = 0
  AND n.name = ? COLLATE BINARY AND n.dropped_snapshot IS NULL
  AND %s
  AND v.name = ? COLLATE BINARY AND v.dropped_snapshot IS NULL`, containmentClauseN),
				Args:            liveArgs,
				ExpectScalarInt: int64Ptr(1),
			},
			// 1: target name must not collide with live table
			{
				SQL:             `SELECT COUNT(*) FROM tables WHERE namespace = ? COLLATE BINARY AND name = ? COLLATE BINARY AND dropped_snapshot IS NULL`,
				Args:            []any{target.namespace, req.NewName},
				ExpectScalarInt: int64Ptr(0),
			},
			// 2: target name must not collide with live view
			{
				SQL:             `SELECT COUNT(*) FROM views WHERE namespace = ? COLLATE BINARY AND name = ? COLLATE BINARY AND dropped_snapshot IS NULL`,
				Args:            []any{target.namespace, req.NewName},
				ExpectScalarInt: int64Ptr(0),
			},
			// 3: allocate snapshot and view_id
			{
				SQL:            `UPDATE meta SET next_snapshot = next_snapshot + 1, schema_version = schema_version + 1, next_view_id = next_view_id + 1 WHERE id = 1 AND name = ? COLLATE BINARY AND dropping = 0`,
				Args:           []any{target.catalog},
				ExpectAffected: int64Ptr(1),
			},
			// 4: snapshot row
			{
				SQL:  `INSERT INTO snapshots(id, ts, author, message, schema_version) SELECT next_snapshot - 1, ?, NULL, 'rename view', schema_version FROM meta WHERE id = 1`,
				Args: []any{nowTS},
			},
			// 5: drop change for old view
			{
				SQL: `INSERT INTO changes(snapshot_id, kind, object_id)
SELECT m.next_snapshot - 1, 'view_dropped', v.id
FROM meta AS m JOIN views AS v ON 1 = 1
WHERE m.id = 1 AND v.namespace = ? COLLATE BINARY AND v.name = ? COLLATE BINARY AND v.dropped_snapshot IS NULL`,
				Args: []any{target.namespace, target.table},
			},
			// 6: insert new view copying dialect & sql_text
			{
				SQL: `INSERT INTO views(id, namespace_id, namespace, name, view_uuid, dialect, sql_text, created_snapshot)
SELECT m.next_view_id - 1, v.namespace_id, v.namespace, ?, ?, v.dialect, v.sql_text, m.next_snapshot - 1
FROM meta AS m JOIN views AS v ON 1 = 1
WHERE m.id = 1 AND v.namespace = ? COLLATE BINARY AND v.name = ? COLLATE BINARY AND v.dropped_snapshot IS NULL`,
				Args: []any{req.NewName, newViewUUID, target.namespace, target.table},
			},
			// 7: create change for new view
			{
				SQL: `INSERT INTO changes(snapshot_id, kind, object_id) SELECT next_snapshot - 1, 'view_created', next_view_id - 1 FROM meta WHERE id = 1`,
			},
			// 8: mark old view dropped
			{
				SQL: `UPDATE views SET dropped_snapshot = (SELECT next_snapshot - 1 FROM meta WHERE id = 1)
WHERE namespace = ? COLLATE BINARY AND name = ? COLLATE BINARY AND dropped_snapshot IS NULL`,
				Args:           []any{target.namespace, target.table},
				ExpectAffected: int64Ptr(1),
			},
			// 9: readback new view
			{
				SQL: `SELECT id, view_uuid, namespace, name, dialect, sql_text FROM views
WHERE namespace = ? COLLATE BINARY AND name = ? COLLATE BINARY AND dropped_snapshot IS NULL LIMIT 1`,
				Args: []any{target.namespace, req.NewName},
			},
		},
	})
	if err != nil {
		var expErr *ExpectFailedError
		if errors.As(err, &expErr) {
			if expErr.Index == 1 || expErr.Index == 2 {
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
	if len(results) != 10 || len(results[9].Rows) != 1 || len(results[9].Rows[0]) != 6 {
		scopedNamespaceRefusal(w, http.StatusServiceUnavailable)
		return
	}
	row := results[9].Rows[0]
	vID, ok1 := row[0].(int64)
	vUUID, ok2 := row[1].(string)
	vNS, ok3 := row[2].(string)
	vName, ok4 := row[3].(string)
	vDialect, ok5 := row[4].(string)
	vSQL, ok6 := row[5].(string)
	if !ok1 || !ok2 || !ok3 || !ok4 || !ok5 || !ok6 {
		scopedNamespaceRefusal(w, http.StatusServiceUnavailable)
		return
	}
	scopedMetadataReply(w, http.StatusOK, scopedViewItemDTO{
		ViewID:    vID,
		ViewUUID:  vUUID,
		Namespace: vNS,
		Name:      vName,
		Dialect:   vDialect,
		SQL:       vSQL,
	}, scopedTableResponseLimit)
}
