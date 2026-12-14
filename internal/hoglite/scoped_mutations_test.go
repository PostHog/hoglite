package hoglite

import (
	"bytes"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func scopedMutationCall(t *testing.T, h http.Handler, method, path, token string, body any) *httptest.ResponseRecorder {
	t.Helper()
	var reader *bytes.Reader
	if body != nil {
		b, err := json.Marshal(body)
		if err != nil {
			t.Fatal(err)
		}
		reader = bytes.NewReader(b)
	}
	var req *http.Request
	if reader != nil {
		req = httptest.NewRequest(method, path, reader)
		req.Header.Set("Content-Type", "application/json")
	} else {
		req = httptest.NewRequest(method, path, nil)
	}
	req.RequestURI = path
	if token != "" {
		if !strings.HasPrefix(token, "Bearer ") {
			token = "Bearer " + token
		}
		req.Header.Set("Authorization", token)
	}
	w := httptest.NewRecorder()
	h.ServeHTTP(w, req)
	return w
}

func upgradeScopedMutationCatalog(t *testing.T, tenant *Tenant, withLegacyContainmentIndex bool) {
	t.Helper()
	stmts := []Statement{
		{SQL: `ALTER TABLE meta ADD COLUMN next_namespace_id INTEGER NOT NULL DEFAULT 100`},
		{SQL: `ALTER TABLE meta ADD COLUMN next_table_id INTEGER NOT NULL DEFAULT 300`},
		{SQL: `ALTER TABLE meta ADD COLUMN next_file_id INTEGER NOT NULL DEFAULT 500`},
		{SQL: `ALTER TABLE meta ADD COLUMN schema_version INTEGER NOT NULL DEFAULT 1`},
	}
	if withLegacyContainmentIndex {
		stmts = append(stmts, Statement{
			SQL: `CREATE UNIQUE INDEX IF NOT EXISTS namespaces_live_containment ON namespaces(contained_field, contained_value) WHERE dropped_snapshot IS NULL AND contained_field IS NOT NULL`,
		})
	}
	stmts = append(stmts,
		Statement{SQL: `ALTER TABLE tables ADD COLUMN comment TEXT`},
		Statement{SQL: `ALTER TABLE tables ADD COLUMN next_row_id INTEGER NOT NULL DEFAULT 0`},
		Statement{SQL: `ALTER TABLE tables ADD COLUMN next_field_id INTEGER NOT NULL DEFAULT 1`},
		Statement{SQL: `ALTER TABLE tables ADD COLUMN schema_version INTEGER NOT NULL DEFAULT 0`},
		Statement{SQL: `ALTER TABLE table_versions ADD COLUMN comment TEXT`},
		Statement{SQL: `CREATE TABLE IF NOT EXISTS table_totals(table_id INTEGER PRIMARY KEY, record_count INTEGER NOT NULL DEFAULT 0, file_count INTEGER NOT NULL DEFAULT 0, file_size_bytes INTEGER NOT NULL DEFAULT 0)`},
		Statement{SQL: `CREATE TABLE IF NOT EXISTS snapshots(id INTEGER PRIMARY KEY, ts TEXT NOT NULL, author TEXT, message TEXT, schema_version INTEGER NOT NULL)`},
		Statement{SQL: `CREATE TABLE IF NOT EXISTS changes(snapshot_id INTEGER NOT NULL, kind TEXT NOT NULL, object_id INTEGER NOT NULL)`},
		Statement{SQL: `CREATE TABLE IF NOT EXISTS views(id INTEGER PRIMARY KEY, namespace_id INTEGER NOT NULL, namespace TEXT NOT NULL, name TEXT NOT NULL, view_uuid TEXT NOT NULL UNIQUE, dialect TEXT NOT NULL, sql_text TEXT NOT NULL, created_snapshot INTEGER NOT NULL, dropped_snapshot INTEGER)`},
		Statement{SQL: `CREATE TABLE IF NOT EXISTS removals(id INTEGER PRIMARY KEY, path TEXT NOT NULL, file_kind TEXT NOT NULL, reason TEXT NOT NULL, queued_snapshot INTEGER NOT NULL, queued_at TEXT NOT NULL, drained_at TEXT)`},
		Statement{SQL: `CREATE TABLE IF NOT EXISTS table_layouts(table_id INTEGER NOT NULL, begin_snapshot INTEGER NOT NULL, end_snapshot INTEGER, object_prefix_field_id INTEGER NOT NULL, PRIMARY KEY(table_id, begin_snapshot))`},
		Statement{SQL: `CREATE TABLE IF NOT EXISTS partition_specs(table_id INTEGER NOT NULL, spec_id INTEGER NOT NULL, fields_json TEXT NOT NULL, begin_snapshot INTEGER NOT NULL, end_snapshot INTEGER, PRIMARY KEY(table_id, spec_id))`},
		Statement{SQL: `CREATE INDEX IF NOT EXISTS files_path ON files(path)`},
		Statement{SQL: `CREATE INDEX IF NOT EXISTS dvs_path ON dvs(path)`},
	)
	scopedNamespaceWrite(t, tenant, "upgrade-to-full-catalog-ddl", stmts...)
}

func TestScopedMutationsLifecycleAndSecurity(t *testing.T) {
	f, s3fx, spy, _, tenant, srv := newScopedTableScanHarness(t)
	spy.denyManifest.Store(true)
	// Upgrade the minimal read fixture to full catalog DDL including the legacy unique containment index.
	upgradeScopedMutationCatalog(t, tenant, true)
	// Configure optional post-neutral patterns: reserved_ro (all mutations blocked) and managed_team_<digits> (schema create/drop blocked).
	roRes, err := compileNamespacePatterns([]string{`^reserved_ro$`})
	if err != nil {
		t.Fatal(err)
	}
	protRes, err := compileNamespacePatterns([]string{`^managed_team_[0-9]+$`})
	if err != nil {
		t.Fatal(err)
	}
	srv.auth.readSession.readOnlyNamespaces = roRes
	srv.auth.readSession.protectedSchemaLifecycle = protRes

	h := srv.Handler()
	base := "/v1/t/" + readSessionTestTenant + "/metadata/v1/catalogs/" + readSessionTestCatalog

	readOnlyTok := scopedTableScanToken(t, f, s3fx, "42",
		"ASIAEXAMPLEALICE0010", "secret-ro", "session-ro", nil)
	team42WriteTok := scopedTableScanToken(t, f, s3fx, "42",
		"ASIAEXAMPLEALICE0011", "secret-w42", "session-w42", func(c map[string]any) {
			c["cat"] = map[string]any{readSessionTestCatalog: []string{"read", "write"}}
			c["prd"] = map[string]any{"team_id": map[string]string{"42": "write"}}
			grants := c["grants"].([]map[string]any)
			grants[0]["prefix"] = "tables/team_id=42/"
			grants[0]["actions"] = readSessionWriteActions
		})
	team43WriteTok := scopedTableScanToken(t, f, s3fx, "43",
		"ASIAEXAMPLEBOB000012", "secret-w43", "session-w43", func(c map[string]any) {
			c["cat"] = map[string]any{readSessionTestCatalog: []string{"read", "write"}}
			c["prd"] = map[string]any{"team_id": map[string]string{"43": "write"}}
			grants := c["grants"].([]map[string]any)
			grants[0]["prefix"] = "tables/team_id=43/"
			grants[0]["actions"] = readSessionWriteActions
		})

	// 1. Read-only session is refused (403) on every mutation route.
	scopedNamespaceWantCode(t, scopedMutationCall(t, h, http.MethodPost, base+"/namespaces", readOnlyTok, createNamespaceReq{Name: "scratch"}), http.StatusForbidden, "forbidden")
	scopedNamespaceWantCode(t, scopedMutationCall(t, h, http.MethodDelete, base+"/namespaces/reports", readOnlyTok, nil), http.StatusForbidden, "forbidden")
	scopedNamespaceWantCode(t, scopedMutationCall(t, h, http.MethodPost, base+"/namespaces/reports/tables", readOnlyTok, createTableReq{
		Name: "t1", Columns: []createTableColumnReq{{Name: "id", Type: "long"}},
	}), http.StatusForbidden, "forbidden")
	scopedNamespaceWantCode(t, scopedMutationCall(t, h, http.MethodDelete, base+"/namespaces/reports/tables/events", readOnlyTok, nil), http.StatusForbidden, "forbidden")

	// 2. Reserved & protected namespaces are refused (403).
	for _, blocked := range []string{"team_42", "information_schema", "reserved_ro", "managed_team_42"} {
		scopedNamespaceWantCode(t, scopedMutationCall(t, h, http.MethodPost, base+"/namespaces", team42WriteTok, createNamespaceReq{Name: blocked}), http.StatusForbidden, "forbidden")
		scopedNamespaceWantCode(t, scopedMutationCall(t, h, http.MethodDelete, base+"/namespaces/"+blocked, team42WriteTok, nil), http.StatusForbidden, "forbidden")
	}
	for _, blocked := range []string{"team_42", "information_schema", "reserved_ro"} {
		scopedNamespaceWantCode(t, scopedMutationCall(t, h, http.MethodPost, base+"/namespaces/"+blocked+"/tables", team42WriteTok, createTableReq{
			Name: "t1", Columns: []createTableColumnReq{{Name: "id", Type: "long"}},
		}), http.StatusForbidden, "forbidden")
	}

	// 3. Team 42 creates a SECOND local schema (proving multi-schema containment works alongside seeded "reports").
	w := scopedMutationCall(t, h, http.MethodPost, base+"/namespaces", team42WriteTok, createNamespaceReq{Name: "scratch"})
	if w.Code != http.StatusCreated {
		t.Fatalf("create namespace status=%d body=%s", w.Code, w.Body.String())
	}
	var nsDTO scopedNamespaceDTO
	if err := json.Unmarshal(w.Body.Bytes(), &nsDTO); err != nil {
		t.Fatal(err)
	}
	if nsDTO.Name != "scratch" || nsDTO.Containment != nil {
		t.Fatalf("unexpected created namespace (expected org-scoped nil containment): %+v", nsDTO)
	}
	// Duplicate create returns 409 Conflict.
	scopedNamespaceWantCode(t, scopedMutationCall(t, h, http.MethodPost, base+"/namespaces", team42WriteTok, createNamespaceReq{Name: "scratch"}), http.StatusConflict, "conflict")

	// 4. Team-contained isolation: team 43 cannot drop or create tables in team 42's contained "reports",
	// while org-scoped "scratch" is visible inside the same org catalog.
	scopedNamespaceWantCode(t, scopedMutationCall(t, h, http.MethodDelete, base+"/namespaces/reports", team43WriteTok, nil), http.StatusNotFound, "not_found")
	scopedNamespaceWantCode(t, scopedMutationCall(t, h, http.MethodPost, base+"/namespaces/reports/tables", team43WriteTok, createTableReq{
		Name: "evil", Columns: []createTableColumnReq{{Name: "id", Type: "long"}},
	}), http.StatusNotFound, "not_found")

	// 5. Team 42 creates a table in "scratch" (and reserved _hog* columns are rejected with 400).
	scopedNamespaceWantCode(t, scopedMutationCall(t, h, http.MethodPost, base+"/namespaces/scratch/tables", team42WriteTok, createTableReq{
		Name: "bad_col", Columns: []createTableColumnReq{{Name: "_hog_row_id", Type: "long"}},
	}), http.StatusBadRequest, "invalid_request")
	w = scopedMutationCall(t, h, http.MethodPost, base+"/namespaces/scratch/tables", team42WriteTok, createTableReq{
		Name: "metrics",
		Columns: []createTableColumnReq{
			{Name: "k", Type: "string"},
			{Name: "v", Type: "long"},
		},
	})
	if w.Code != http.StatusCreated {
		t.Fatalf("create table status=%d body=%s", w.Code, w.Body.String())
	}
	var tblDTO scopedTableDTO
	if err := json.Unmarshal(w.Body.Bytes(), &tblDTO); err != nil {
		t.Fatal(err)
	}
	if tblDTO.Name != "metrics" || tblDTO.Namespace != "scratch" || len(tblDTO.Columns) != 2 {
		t.Fatalf("unexpected created table: %+v", tblDTO)
	}
	// Non-empty schema drop returns 409 Conflict.
	scopedNamespaceWantCode(t, scopedMutationCall(t, h, http.MethodDelete, base+"/namespaces/scratch", team42WriteTok, nil), http.StatusConflict, "conflict")

	// 6. Out-of-scope file URI on COMMIT is refused (403) without changing the snapshot.
	scopedNamespaceWantCode(t, scopedMutationCall(t, h, http.MethodPost, base+"/namespaces/scratch/tables/metrics/commit", team42WriteTok, commitTableReq{
		TableUUID:      tblDTO.TableUUID,
		BaseSnapshotID: tblDTO.ReadSnapshotID,
		AddFiles: []commitAddFileReq{{
			Path: "s3://example-customer/tables/team_id=43/stolen.parquet", RecordCount: 1, FileSizeBytes: 64,
		}},
	}), http.StatusForbidden, "forbidden")

	// 7. Stale base_snapshot_id or wrong table_uuid returns 409 Conflict.
	scopedNamespaceWantCode(t, scopedMutationCall(t, h, http.MethodPost, base+"/namespaces/scratch/tables/metrics/commit", team42WriteTok, commitTableReq{
		TableUUID:      tblDTO.TableUUID,
		BaseSnapshotID: tblDTO.ReadSnapshotID - 1,
		AddFiles: []commitAddFileReq{{
			Path: "s3://example-customer/tables/team_id=42/stale.parquet", RecordCount: 1, FileSizeBytes: 64,
		}},
	}), http.StatusConflict, "conflict")
	scopedNamespaceWantCode(t, scopedMutationCall(t, h, http.MethodPost, base+"/namespaces/scratch/tables/metrics/commit", team42WriteTok, commitTableReq{
		TableUUID:      "99999999-9999-4999-8999-999999999999",
		BaseSnapshotID: tblDTO.ReadSnapshotID,
		AddFiles: []commitAddFileReq{{
			Path: "s3://example-customer/tables/team_id=42/wronguuid.parquet", RecordCount: 1, FileSizeBytes: 64,
		}},
	}), http.StatusConflict, "conflict")

	// Undrained removal path on COMMIT is refused (409 Conflict).
	scopedNamespaceWrite(t, tenant, "seed-undrained-removal",
		Statement{SQL: `INSERT INTO removals(id, path, file_kind, reason, queued_snapshot, queued_at, drained_at) VALUES(1, 's3://example-customer/tables/team_id=42/queued.parquet', 'data', 'trino_upload', 1, '2026-01-01T00:00:00Z', NULL)`},
	)
	scopedNamespaceWantCode(t, scopedMutationCall(t, h, http.MethodPost, base+"/namespaces/scratch/tables/metrics/commit", team42WriteTok, commitTableReq{
		TableUUID:      tblDTO.TableUUID,
		BaseSnapshotID: tblDTO.ReadSnapshotID,
		AddFiles: []commitAddFileReq{{
			Path: "s3://example-customer/tables/team_id=42/queued.parquet", RecordCount: 1, FileSizeBytes: 64,
		}},
	}), http.StatusConflict, "conflict")

	// 8. Valid INSERT commit succeeds and is visible via typed GET scan.
	w = scopedMutationCall(t, h, http.MethodPost, base+"/namespaces/scratch/tables/metrics/commit", team42WriteTok, commitTableReq{
		TableUUID:      tblDTO.TableUUID,
		BaseSnapshotID: tblDTO.ReadSnapshotID,
		AddFiles: []commitAddFileReq{{
			Path: "s3://example-customer/tables/team_id=42/scratch-part-1.parquet", RecordCount: 3, FileSizeBytes: 512,
		}},
	})
	if w.Code != http.StatusOK {
		t.Fatalf("commit insert status=%d body=%s", w.Code, w.Body.String())
	}
	var commitResp commitTableResp
	if err := json.Unmarshal(w.Body.Bytes(), &commitResp); err != nil {
		t.Fatal(err)
	}
	if commitResp.SnapshotID <= tblDTO.ReadSnapshotID || commitResp.FilesAdded != 1 {
		t.Fatalf("unexpected commit resp: %+v", commitResp)
	}

	// Read back via typed scan GET.
	scanPath := fmt.Sprintf("%s/namespaces/scratch/tables/metrics/scan?snapshot=%d&table_uuid=%s", base, commitResp.SnapshotID, tblDTO.TableUUID)
	w = scopedNamespaceCall(t, h, scanPath, readOnlyTok)
	if w.Code != http.StatusOK {
		t.Fatalf("scan after commit status=%d body=%s", w.Code, w.Body.String())
	}
	var scanDTO scopedScanDTO
	if err := json.Unmarshal(w.Body.Bytes(), &scanDTO); err != nil {
		t.Fatal(err)
	}
	if len(scanDTO.Files) != 1 || scanDTO.Files[0].DataFile.Path != "s3://example-customer/tables/team_id=42/scratch-part-1.parquet" {
		t.Fatalf("unexpected scan after insert: %+v", scanDTO)
	}

	// 9. Valid DELETE (DV) commit attaches deletion vector to data_file_id.
	dataFileID := scanDTO.Files[0].DataFile.DataFileID
	// Read-only session COMMIT is refused (403), and out-of-scope DV URI is refused (403).
	scopedNamespaceWantCode(t, scopedMutationCall(t, h, http.MethodPost, base+"/namespaces/scratch/tables/metrics/commit", readOnlyTok, commitTableReq{
		TableUUID: tblDTO.TableUUID, BaseSnapshotID: commitResp.SnapshotID,
		AddDeleteFiles: []commitAddDeleteFileReq{{
			DataFileID: dataFileID, Path: "s3://example-customer/tables/team_id=42/dv-ro.puffin", DeleteCount: 1, FileSizeBytes: 64,
		}},
	}), http.StatusForbidden, "forbidden")
	scopedNamespaceWantCode(t, scopedMutationCall(t, h, http.MethodPost, base+"/namespaces/scratch/tables/metrics/commit", team42WriteTok, commitTableReq{
		TableUUID: tblDTO.TableUUID, BaseSnapshotID: commitResp.SnapshotID,
		AddDeleteFiles: []commitAddDeleteFileReq{{
			DataFileID: dataFileID, Path: "s3://example-customer/tables/team_id=43/dv-bad.puffin", DeleteCount: 1, FileSizeBytes: 64,
		}},
	}), http.StatusForbidden, "forbidden")
	// Over-count DV (delete_count > record_count=3) is refused (409).
	scopedNamespaceWantCode(t, scopedMutationCall(t, h, http.MethodPost, base+"/namespaces/scratch/tables/metrics/commit", team42WriteTok, commitTableReq{
		TableUUID: tblDTO.TableUUID, BaseSnapshotID: commitResp.SnapshotID,
		AddDeleteFiles: []commitAddDeleteFileReq{{
			DataFileID: dataFileID, Path: "s3://example-customer/tables/team_id=42/dv-over.puffin", DeleteCount: 4, FileSizeBytes: 64,
		}},
	}), http.StatusConflict, "conflict")

	w = scopedMutationCall(t, h, http.MethodPost, base+"/namespaces/scratch/tables/metrics/commit", team42WriteTok, commitTableReq{
		TableUUID:      tblDTO.TableUUID,
		BaseSnapshotID: commitResp.SnapshotID,
		AddDeleteFiles: []commitAddDeleteFileReq{{
			DataFileID: dataFileID, Path: "s3://example-customer/tables/team_id=42/scratch-dv-1.puffin", DeleteCount: 2, FileSizeBytes: 128,
		}},
	})
	if w.Code != http.StatusOK {
		t.Fatalf("commit delete status=%d body=%s", w.Code, w.Body.String())
	}
	var dvCommit commitTableResp
	if err := json.Unmarshal(w.Body.Bytes(), &dvCommit); err != nil {
		t.Fatal(err)
	}
	if dvCommit.DeletesAdded != 1 {
		t.Fatalf("unexpected dv commit resp: %+v", dvCommit)
	}
	// Shrinking replacement DV (delete_count=1 < existing 2) is refused (409) to prevent row resurrection.
	scopedNamespaceWantCode(t, scopedMutationCall(t, h, http.MethodPost, base+"/namespaces/scratch/tables/metrics/commit", team42WriteTok, commitTableReq{
		TableUUID:      tblDTO.TableUUID,
		BaseSnapshotID: dvCommit.SnapshotID,
		AddDeleteFiles: []commitAddDeleteFileReq{{
			DataFileID: dataFileID, Path: "s3://example-customer/tables/team_id=42/dv-shrink.puffin", DeleteCount: 1, FileSizeBytes: 64,
		}},
	}), http.StatusConflict, "conflict")

	// 10. DROP TABLE and DROP SCHEMA reject mismatched identity fences (409) and succeed with matching fences.
	scopedNamespaceWantCode(t, scopedMutationCall(t, h, http.MethodDelete, base+"/namespaces/scratch/tables/metrics?table_uuid=99999999-9999-4999-8999-999999999999", team42WriteTok, nil), http.StatusConflict, "conflict")
	w = scopedMutationCall(t, h, http.MethodDelete, base+"/namespaces/scratch/tables/metrics?table_uuid="+tblDTO.TableUUID, team42WriteTok, nil)
	if w.Code != http.StatusOK {
		t.Fatalf("drop table status=%d body=%s", w.Code, w.Body.String())
	}
	scopedNamespaceWantCode(t, scopedMutationCall(t, h, http.MethodDelete, fmt.Sprintf("%s/namespaces/scratch?namespace_id=%d", base, nsDTO.ID+999), team42WriteTok, nil), http.StatusConflict, "conflict")
	w = scopedMutationCall(t, h, http.MethodDelete, fmt.Sprintf("%s/namespaces/scratch?namespace_id=%d", base, nsDTO.ID), team42WriteTok, nil)
	if w.Code != http.StatusOK {
		t.Fatalf("drop namespace status=%d body=%s", w.Code, w.Body.String())
	}
	// Dropped namespace is now 404.
	scopedNamespaceWantCode(t, scopedNamespaceCall(t, h, base+"/namespaces/scratch", team42WriteTok), http.StatusNotFound, "not_found")
}

func TestScopedCommitTableLevelFence(t *testing.T) {
	f, s3fx, spy, _, tenant, srv := newScopedTableScanHarness(t)
	spy.denyManifest.Store(true)
	upgradeScopedMutationCatalog(t, tenant, false)
	team42WriteTok := scopedTableScanToken(t, f, s3fx, "42",
		"ASIAEXAMPLEALICE0021", "secret-w42", "session-w42", func(c map[string]any) {
			c["cat"] = map[string]any{readSessionTestCatalog: []string{"read", "write"}}
			c["prd"] = map[string]any{"team_id": map[string]string{"42": "write"}}
			grants := c["grants"].([]map[string]any)
			grants[0]["prefix"] = "tables/team_id=42/"
			grants[0]["actions"] = readSessionWriteActions
		})
	base := "/v1/t/" + readSessionTestTenant + "/metadata/v1/catalogs/" + readSessionTestCatalog
	h := srv.Handler()

	// Create namespace scratch and two tables: alpha and beta.
	w := scopedMutationCall(t, h, http.MethodPost, base+"/namespaces", team42WriteTok, createNamespaceReq{Name: "scratch"})
	if w.Code != http.StatusCreated {
		t.Fatalf("create namespace status=%d body=%s", w.Code, w.Body.String())
	}
	w = scopedMutationCall(t, h, http.MethodPost, base+"/namespaces/scratch/tables", team42WriteTok, createTableReq{
		Name:    "alpha",
		Columns: []createTableColumnReq{{Name: "id", Type: "long"}, {Name: "extra", Type: "string"}},
	})
	if w.Code != http.StatusCreated {
		t.Fatalf("create alpha status=%d body=%s", w.Code, w.Body.String())
	}
	var alphaDTO scopedTableDTO
	if err := json.Unmarshal(w.Body.Bytes(), &alphaDTO); err != nil {
		t.Fatal(err)
	}
	alphaBase := alphaDTO.ReadSnapshotID

	// Creating beta advances the catalog-wide head snapshot, but does NOT touch alpha.
	w = scopedMutationCall(t, h, http.MethodPost, base+"/namespaces/scratch/tables", team42WriteTok, createTableReq{
		Name:    "beta",
		Columns: []createTableColumnReq{{Name: "id", Type: "long"}},
	})
	if w.Code != http.StatusCreated {
		t.Fatalf("create beta status=%d body=%s", w.Code, w.Body.String())
	}
	var betaDTO scopedTableDTO
	if err := json.Unmarshal(w.Body.Bytes(), &betaDTO); err != nil {
		t.Fatal(err)
	}

	// 1. Append to alpha with alphaBase (older than catalog head) succeeds because alpha DDL did not change.
	w = scopedMutationCall(t, h, http.MethodPost, base+"/namespaces/scratch/tables/alpha/commit", team42WriteTok, commitTableReq{
		TableUUID:      alphaDTO.TableUUID,
		BaseSnapshotID: alphaBase,
		AddFiles: []commitAddFileReq{{
			Path: "s3://example-customer/tables/team_id=42/alpha-1.parquet", RecordCount: 5, FileSizeBytes: 512,
		}},
	})
	if w.Code != http.StatusOK {
		t.Fatalf("commit to alpha after unrelated beta DDL failed: status=%d body=%s", w.Code, w.Body.String())
	}

	// 2. Concurrent append to the SAME busy table alpha from the same alphaBase ALSO succeeds (append-only fences on DDL only).
	w = scopedMutationCall(t, h, http.MethodPost, base+"/namespaces/scratch/tables/alpha/commit", team42WriteTok, commitTableReq{
		TableUUID:      alphaDTO.TableUUID,
		BaseSnapshotID: alphaBase,
		AddFiles: []commitAddFileReq{{
			Path: "s3://example-customer/tables/team_id=42/alpha-2.parquet", RecordCount: 4, FileSizeBytes: 256,
		}},
	})
	if w.Code != http.StatusOK {
		t.Fatalf("concurrent append to busy table alpha failed: status=%d body=%s", w.Code, w.Body.String())
	}
	var alphaCommit1 commitTableResp
	if err := json.Unmarshal(w.Body.Bytes(), &alphaCommit1); err != nil {
		t.Fatal(err)
	}

	// 2b. Replaying the exact same append path (e.g. retry after lost response) MUST fail with 409
	// instead of double-registering the Parquet file.
	scopedNamespaceWantCode(t, scopedMutationCall(t, h, http.MethodPost, base+"/namespaces/scratch/tables/alpha/commit", team42WriteTok, commitTableReq{
		TableUUID:      alphaDTO.TableUUID,
		BaseSnapshotID: alphaBase,
		AddFiles: []commitAddFileReq{{
			Path: "s3://example-customer/tables/team_id=42/alpha-1.parquet", RecordCount: 5, FileSizeBytes: 512,
		}},
	}), http.StatusConflict, "conflict")

	// 2c. Duplicate paths within a single commit batch MUST fail with 400 before opening a write tx.
	scopedNamespaceWantCode(t, scopedMutationCall(t, h, http.MethodPost, base+"/namespaces/scratch/tables/alpha/commit", team42WriteTok, commitTableReq{
		TableUUID:      alphaDTO.TableUUID,
		BaseSnapshotID: alphaBase,
		AddFiles: []commitAddFileReq{
			{Path: "s3://example-customer/tables/team_id=42/alpha-dup-batch.parquet", RecordCount: 1, FileSizeBytes: 128},
			{Path: "s3://example-customer/tables/team_id=42/alpha-dup-batch.parquet", RecordCount: 1, FileSizeBytes: 128},
		},
	}), http.StatusBadRequest, "invalid_request")

	// 3. Committing to beta advances catalog head again, but alpha is still untouched since alphaCommit1.
	w = scopedMutationCall(t, h, http.MethodPost, base+"/namespaces/scratch/tables/beta/commit", team42WriteTok, commitTableReq{
		TableUUID:      betaDTO.TableUUID,
		BaseSnapshotID: betaDTO.ReadSnapshotID,
		AddFiles: []commitAddFileReq{{
			Path: "s3://example-customer/tables/team_id=42/beta-1.parquet", RecordCount: 2, FileSizeBytes: 256,
		}},
	})
	if w.Code != http.StatusOK {
		t.Fatalf("commit to beta status=%d body=%s", w.Code, w.Body.String())
	}

	// 4. Look up alpha's file ids, then commit a DV to alpha using alphaCommit1.SnapshotID (older than catalog head).
	w = scopedNamespaceCall(t, h, fmt.Sprintf("%s/namespaces/scratch/tables/alpha/scan?snapshot=%d&table_uuid=%s", base, alphaCommit1.SnapshotID, alphaDTO.TableUUID), team42WriteTok)
	if w.Code != http.StatusOK {
		t.Fatalf("scan alpha status=%d body=%s", w.Code, w.Body.String())
	}
	var scanDTO scopedScanDTO
	if err := json.Unmarshal(w.Body.Bytes(), &scanDTO); err != nil {
		t.Fatal(err)
	}
	if len(scanDTO.Files) != 2 {
		t.Fatalf("expected 2 files in alpha, got %d", len(scanDTO.Files))
	}
	dataFileID1 := scanDTO.Files[0].DataFile.DataFileID
	dataFileID2 := scanDTO.Files[1].DataFile.DataFileID

	w = scopedMutationCall(t, h, http.MethodPost, base+"/namespaces/scratch/tables/alpha/commit", team42WriteTok, commitTableReq{
		TableUUID:      alphaDTO.TableUUID,
		BaseSnapshotID: alphaCommit1.SnapshotID,
		AddDeleteFiles: []commitAddDeleteFileReq{{
			DataFileID: dataFileID1, Path: "s3://example-customer/tables/team_id=42/alpha-dv-1.puffin", DeleteCount: 1, FileSizeBytes: 64,
		}},
	})
	if w.Code != http.StatusOK {
		t.Fatalf("DV commit to alpha after unrelated beta commit failed: status=%d body=%s", w.Code, w.Body.String())
	}
	var alphaCommit2 commitTableResp
	if err := json.Unmarshal(w.Body.Bytes(), &alphaCommit2); err != nil {
		t.Fatal(err)
	}

	// 4b. Duplicate DV paths within one commit batch and cross-list (add_files + add_delete_files)
	// path collisions MUST fail with 400.
	scopedNamespaceWantCode(t, scopedMutationCall(t, h, http.MethodPost, base+"/namespaces/scratch/tables/alpha/commit", team42WriteTok, commitTableReq{
		TableUUID:      alphaDTO.TableUUID,
		BaseSnapshotID: alphaCommit1.SnapshotID,
		AddDeleteFiles: []commitAddDeleteFileReq{
			{DataFileID: dataFileID1, Path: "s3://example-customer/tables/team_id=42/alpha-dv-dup.puffin", DeleteCount: 1, FileSizeBytes: 64},
			{DataFileID: dataFileID2, Path: "s3://example-customer/tables/team_id=42/alpha-dv-dup.puffin", DeleteCount: 1, FileSizeBytes: 64},
		},
	}), http.StatusBadRequest, "invalid_request")
	scopedNamespaceWantCode(t, scopedMutationCall(t, h, http.MethodPost, base+"/namespaces/scratch/tables/alpha/commit", team42WriteTok, commitTableReq{
		TableUUID:      alphaDTO.TableUUID,
		BaseSnapshotID: alphaCommit2.SnapshotID,
		AddFiles:       []commitAddFileReq{{Path: "s3://example-customer/tables/team_id=42/cross-list.parquet", RecordCount: 1, FileSizeBytes: 64}},
		AddDeleteFiles: []commitAddDeleteFileReq{{DataFileID: dataFileID2, Path: "s3://example-customer/tables/team_id=42/cross-list.parquet", DeleteCount: 1, FileSizeBytes: 64}},
	}), http.StatusBadRequest, "invalid_request")

	// 4c. Catalog-wide path exclusivity at current head:
	// - Reusing an already-committed DV path on a different live data file returns 409.
	// - Reusing an already-committed data file path as a DV (cross-kind) returns 409.
	// - Reusing a path registered on another table (alpha-1.parquet on beta) returns 409.
	scopedNamespaceWantCode(t, scopedMutationCall(t, h, http.MethodPost, base+"/namespaces/scratch/tables/alpha/commit", team42WriteTok, commitTableReq{
		TableUUID:      alphaDTO.TableUUID,
		BaseSnapshotID: alphaCommit2.SnapshotID,
		AddDeleteFiles: []commitAddDeleteFileReq{{
			DataFileID: dataFileID2, Path: "s3://example-customer/tables/team_id=42/alpha-dv-1.puffin", DeleteCount: 1, FileSizeBytes: 64,
		}},
	}), http.StatusConflict, "conflict")
	scopedNamespaceWantCode(t, scopedMutationCall(t, h, http.MethodPost, base+"/namespaces/scratch/tables/alpha/commit", team42WriteTok, commitTableReq{
		TableUUID:      alphaDTO.TableUUID,
		BaseSnapshotID: alphaCommit2.SnapshotID,
		AddDeleteFiles: []commitAddDeleteFileReq{{
			DataFileID: dataFileID2, Path: "s3://example-customer/tables/team_id=42/alpha-1.parquet", DeleteCount: 1, FileSizeBytes: 64,
		}},
	}), http.StatusConflict, "conflict")
	scopedNamespaceWantCode(t, scopedMutationCall(t, h, http.MethodPost, base+"/namespaces/scratch/tables/beta/commit", team42WriteTok, commitTableReq{
		TableUUID:      betaDTO.TableUUID,
		BaseSnapshotID: alphaCommit2.SnapshotID,
		AddFiles: []commitAddFileReq{{
			Path: "s3://example-customer/tables/team_id=42/alpha-1.parquet", RecordCount: 1, FileSizeBytes: 64,
		}},
	}), http.StatusConflict, "conflict")

	// 5. Stale DV commit to alpha using alphaCommit1.SnapshotID AFTER alphaCommit2 touched alpha MUST fail with 409.
	scopedNamespaceWantCode(t, scopedMutationCall(t, h, http.MethodPost, base+"/namespaces/scratch/tables/alpha/commit", team42WriteTok, commitTableReq{
		TableUUID:      alphaDTO.TableUUID,
		BaseSnapshotID: alphaCommit1.SnapshotID,
		AddDeleteFiles: []commitAddDeleteFileReq{{
			DataFileID: dataFileID2, Path: "s3://example-customer/tables/team_id=42/alpha-dv-stale.puffin", DeleteCount: 1, FileSizeBytes: 64,
		}},
	}), http.StatusConflict, "conflict")

	// 6. End-only file retirement (without adding any replacement) conflicts with a stale DV commit from alphaCommit2.
	retireSnap := alphaCommit2.SnapshotID + 1
	scopedNamespaceWrite(t, tenant, "retire-file-end-only",
		Statement{SQL: `UPDATE meta SET next_snapshot = ? WHERE id = 1`, Args: []any{retireSnap + 1}},
		Statement{SQL: `UPDATE files SET end_snapshot = ? WHERE id = ?`, Args: []any{retireSnap, dataFileID2}},
	)
	scopedNamespaceWantCode(t, scopedMutationCall(t, h, http.MethodPost, base+"/namespaces/scratch/tables/alpha/commit", team42WriteTok, commitTableReq{
		TableUUID:      alphaDTO.TableUUID,
		BaseSnapshotID: alphaCommit2.SnapshotID,
		AddDeleteFiles: []commitAddDeleteFileReq{{
			DataFileID: dataFileID1, Path: "s3://example-customer/tables/team_id=42/alpha-dv-after-retire.puffin", DeleteCount: 2, FileSizeBytes: 64,
		}},
	}), http.StatusConflict, "conflict")

	// 7. End-only column drop (without adding any new column) conflicts with a stale append from retireSnap.
	dropColSnap := retireSnap + 1
	scopedNamespaceWrite(t, tenant, "drop-column-end-only",
		Statement{SQL: `UPDATE meta SET next_snapshot = ? WHERE id = 1`, Args: []any{dropColSnap + 1}},
		Statement{SQL: `UPDATE columns SET end_snapshot = ? WHERE table_id = (SELECT id FROM tables WHERE table_uuid = ?) AND name = 'extra'`, Args: []any{dropColSnap, alphaDTO.TableUUID}},
	)
	scopedNamespaceWantCode(t, scopedMutationCall(t, h, http.MethodPost, base+"/namespaces/scratch/tables/alpha/commit", team42WriteTok, commitTableReq{
		TableUUID:      alphaDTO.TableUUID,
		BaseSnapshotID: retireSnap,
		AddFiles: []commitAddFileReq{{
			Path: "s3://example-customer/tables/team_id=42/alpha-after-col-drop.parquet", RecordCount: 1, FileSizeBytes: 128,
		}},
	}), http.StatusConflict, "conflict")

	// 7b. Pre-creation base_snapshot_id (< created_snapshot) MUST fail with 409 while still within retention.
	// Use beta (created at betaDTO.ReadSnapshotID > earliest_snapshot_id=1, no intervening DDL) so this
	// isolates the created_snapshot check from the retention floor.
	scopedNamespaceWantCode(t, scopedMutationCall(t, h, http.MethodPost, base+"/namespaces/scratch/tables/beta/commit", team42WriteTok, commitTableReq{
		TableUUID:      betaDTO.TableUUID,
		BaseSnapshotID: betaDTO.ReadSnapshotID - 1,
		AddFiles: []commitAddFileReq{{
			Path: "s3://example-customer/tables/team_id=42/beta-precreate.parquet", RecordCount: 1, FileSizeBytes: 128,
		}},
	}), http.StatusConflict, "conflict")

	// 8. Expired base_snapshot_id (< meta.earliest_snapshot_id) MUST fail with 409.
	// Use beta (which has no intervening DDL) so this assertion isolates the retention-floor check.
	scopedNamespaceWrite(t, tenant, "advance-retention-floor",
		Statement{SQL: `UPDATE meta SET earliest_snapshot_id = ? WHERE id = 1`, Args: []any{dropColSnap}},
	)
	scopedNamespaceWantCode(t, scopedMutationCall(t, h, http.MethodPost, base+"/namespaces/scratch/tables/beta/commit", team42WriteTok, commitTableReq{
		TableUUID:      betaDTO.TableUUID,
		BaseSnapshotID: betaDTO.ReadSnapshotID,
		AddFiles: []commitAddFileReq{{
			Path: "s3://example-customer/tables/team_id=42/beta-expired.parquet", RecordCount: 1, FileSizeBytes: 128,
		}},
	}), http.StatusConflict, "conflict")

	// 9. Future base_snapshot_id (> catalog head) MUST fail with 409.
	scopedNamespaceWantCode(t, scopedMutationCall(t, h, http.MethodPost, base+"/namespaces/scratch/tables/alpha/commit", team42WriteTok, commitTableReq{
		TableUUID:      alphaDTO.TableUUID,
		BaseSnapshotID: dropColSnap + 99,
		AddFiles: []commitAddFileReq{{
			Path: "s3://example-customer/tables/team_id=42/alpha-future.parquet", RecordCount: 1, FileSizeBytes: 128,
		}},
	}), http.StatusConflict, "conflict")
}

func TestScopedNamespaceIsolationAndProtection(t *testing.T) {
	f, s3fx, spy, _, tenant, srv := newScopedTableScanHarness(t)
	spy.denyManifest.Store(true)
	upgradeScopedMutationCatalog(t, tenant, true)

	h := srv.Handler()
	base := "/v1/t/" + readSessionTestTenant + "/metadata/v1/catalogs/" + readSessionTestCatalog
	team42WriteTok := scopedTableScanToken(t, f, s3fx, "42",
		"ASIAEXAMPLEALICE0011", "secret-w42", "session-w42", func(c map[string]any) {
			c["cat"] = map[string]any{readSessionTestCatalog: []string{"read", "write"}}
			c["prd"] = map[string]any{"team_id": map[string]string{"42": "write"}}
			grants := c["grants"].([]map[string]any)
			grants[0]["prefix"] = "tables/team_id=42/"
			grants[0]["actions"] = readSessionWriteActions
		})
	team43WriteTok := scopedTableScanToken(t, f, s3fx, "43",
		"ASIAEXAMPLEBOB000012", "secret-w43", "session-w43", func(c map[string]any) {
			c["cat"] = map[string]any{readSessionTestCatalog: []string{"read", "write"}}
			c["prd"] = map[string]any{"team_id": map[string]string{"43": "write"}}
			grants := c["grants"].([]map[string]any)
			grants[0]["prefix"] = "tables/team_id=43/"
			grants[0]["actions"] = readSessionWriteActions
		})

	// 1. Default protected schema lifecycle blocks local_team_<digits> create/drop
	// even when no custom HL_SCOPED_NAMESPACE_PROTECTED_SCHEMA_PATTERNS are configured.
	for _, blocked := range []string{"local_team_42", "local_team_43", "local_team_007"} {
		scopedNamespaceWantCode(t, scopedMutationCall(t, h, http.MethodPost, base+"/namespaces", team42WriteTok, createNamespaceReq{Name: blocked}), http.StatusForbidden, "forbidden")
		scopedNamespaceWantCode(t, scopedMutationCall(t, h, http.MethodDelete, base+"/namespaces/"+blocked, team42WriteTok, nil), http.StatusForbidden, "forbidden")
	}

	// Service-managed local_team_42 still allows table DDL/DML for owning team 42,
	// while remaining invisible (404) to team 43 and undroppable (403) by team 42.
	scopedNamespaceWrite(t, tenant, "seed-managed-local-team-42",
		Statement{SQL: `DROP INDEX IF EXISTS namespaces_live_containment`},
		Statement{SQL: `CREATE INDEX IF NOT EXISTS namespaces_live_containment ON namespaces(contained_field, contained_value) WHERE dropped_snapshot IS NULL AND contained_field IS NOT NULL`},
		Statement{SQL: `INSERT INTO namespaces(id, name, created_snapshot, dropped_snapshot, contained_field, contained_value) VALUES(50, 'local_team_42', 1, NULL, 'team_id', 42)`},
	)
	scopedNamespaceWantCode(t, scopedMutationCall(t, h, http.MethodDelete, base+"/namespaces/local_team_42", team42WriteTok, nil), http.StatusForbidden, "forbidden")
	w := scopedMutationCall(t, h, http.MethodPost, base+"/namespaces/local_team_42/tables", team42WriteTok, createTableReq{
		Name: "events_local", Columns: []createTableColumnReq{{Name: "id", Type: "long"}},
	})
	if w.Code != http.StatusCreated {
		t.Fatalf("create table in managed local_team_42 status=%d body=%s", w.Code, w.Body.String())
	}
	var managedTbl scopedTableDTO
	if err := json.Unmarshal(w.Body.Bytes(), &managedTbl); err != nil {
		t.Fatal(err)
	}
	w = scopedMutationCall(t, h, http.MethodPost, base+"/namespaces/local_team_42/tables/events_local/commit", team42WriteTok, commitTableReq{
		TableUUID:      managedTbl.TableUUID,
		BaseSnapshotID: managedTbl.ReadSnapshotID,
		AddFiles: []commitAddFileReq{{
			Path: "s3://example-customer/tables/team_id=42/local-1.parquet", RecordCount: 2, FileSizeBytes: 128,
		}},
	})
	if w.Code != http.StatusOK {
		t.Fatalf("commit to managed local_team_42 table status=%d body=%s", w.Code, w.Body.String())
	}
	scopedNamespaceWantCode(t, scopedMutationCall(t, h, http.MethodPost, base+"/namespaces/local_team_42/tables", team43WriteTok, createTableReq{
		Name: "evil", Columns: []createTableColumnReq{{Name: "id", Type: "long"}},
	}), http.StatusNotFound, "not_found")

	// 2. Org-scoped local namespaces are visible across logins in the same org catalog and
	// collide with 409 Conflict; team-contained namespaces owned by another team return 403
	// on create collision and 404 on read.
	w = scopedMutationCall(t, h, http.MethodPost, base+"/namespaces", team42WriteTok, createNamespaceReq{Name: "shared_name"})
	if w.Code != http.StatusCreated {
		t.Fatalf("team 42 create shared_name status=%d body=%s", w.Code, w.Body.String())
	}
	scopedNamespaceWantCode(t, scopedMutationCall(t, h, http.MethodPost, base+"/namespaces", team42WriteTok, createNamespaceReq{Name: "shared_name"}), http.StatusConflict, "conflict")
	scopedNamespaceWantCode(t, scopedMutationCall(t, h, http.MethodPost, base+"/namespaces", team43WriteTok, createNamespaceReq{Name: "shared_name"}), http.StatusConflict, "conflict")
	// Collision with a legacy team-contained namespace owned by another team returns 403 Forbidden.
	scopedNamespaceWantCode(t, scopedMutationCall(t, h, http.MethodPost, base+"/namespaces", team43WriteTok, createNamespaceReq{Name: "reports"}), http.StatusForbidden, "forbidden")
	// Org-scoped shared_name is readable by both callers; team-contained reports is hidden (404) from team 43.
	if w := scopedNamespaceCall(t, h, base+"/namespaces/shared_name", team42WriteTok); w.Code != http.StatusOK {
		t.Fatalf("team 42 read shared_name status=%d body=%s", w.Code, w.Body.String())
	}
	if w := scopedNamespaceCall(t, h, base+"/namespaces/shared_name", team43WriteTok); w.Code != http.StatusOK {
		t.Fatalf("team 43 read org-scoped shared_name status=%d body=%s", w.Code, w.Body.String())
	}
	scopedNamespaceWantCode(t, scopedNamespaceCall(t, h, base+"/namespaces/reports", team43WriteTok), http.StatusNotFound, "not_found")

	// 3. Per-team live namespace cap prevents one team from squatting unlimited names,
	// without affecting other teams or counting dropped namespaces.
	if got := srv.auth.readSession.maxLiveNamespacesPerTeam(); got != scopedMutationDefaultMaxNamespacesPerTeam {
		t.Fatalf("unexpected default max namespaces per team: %d", got)
	}
	srv.auth.readSession.maxNamespacesPerTeam = 5
	// Team 43 starts with 3 visible live namespaces ("other", "uncontained", "shared_name").
	if w := scopedMutationCall(t, h, http.MethodPost, base+"/namespaces", team43WriteTok, createNamespaceReq{Name: "ns_a"}); w.Code != http.StatusCreated {
		t.Fatalf("team 43 create ns_a (4/5) status=%d body=%s", w.Code, w.Body.String())
	}
	if w := scopedMutationCall(t, h, http.MethodPost, base+"/namespaces", team43WriteTok, createNamespaceReq{Name: "ns_b"}); w.Code != http.StatusCreated {
		t.Fatalf("team 43 create ns_b (5/5) status=%d body=%s", w.Code, w.Body.String())
	}
	// 6th live namespace is refused (403), while own duplicate still reports 409.
	scopedNamespaceWantCode(t, scopedMutationCall(t, h, http.MethodPost, base+"/namespaces", team43WriteTok, createNamespaceReq{Name: "ns_c"}), http.StatusForbidden, "forbidden")
	scopedNamespaceWantCode(t, scopedMutationCall(t, h, http.MethodPost, base+"/namespaces", team43WriteTok, createNamespaceReq{Name: "ns_b"}), http.StatusConflict, "conflict")
	// Dropping ns_b frees a slot so ns_c succeeds.
	if w := scopedMutationCall(t, h, http.MethodDelete, base+"/namespaces/ns_b", team43WriteTok, nil); w.Code != http.StatusOK {
		t.Fatalf("team 43 drop ns_b status=%d body=%s", w.Code, w.Body.String())
	}
	if w := scopedMutationCall(t, h, http.MethodPost, base+"/namespaces", team43WriteTok, createNamespaceReq{Name: "ns_c"}); w.Code != http.StatusCreated {
		t.Fatalf("team 43 create ns_c after drop status=%d body=%s", w.Code, w.Body.String())
	}
}

func TestScopedMultiTeamLifecycle(t *testing.T) {
	f, s3fx, _, _, tenant, srv := newScopedTableScanHarness(t)
	upgradeScopedMutationCatalog(t, tenant, false)
	h := srv.Handler()
	multiWriteTok := scopedTableScanToken(t, f, s3fx, "42",
		"ASIAEXAMPLEMULTI0001", "secret-multi", "session-multi", func(c map[string]any) {
			c["cat"] = map[string]any{readSessionTestCatalog: []string{"read", "write"}}
			c["prd"] = map[string]any{"team_id": map[string]string{"42": "write", "43": "write"}}
			origGrants := c["grants"].([]map[string]any)
			origGrants[0]["prefix"] = "data/"
			origGrants[0]["actions"] = readSessionWriteActions
			c["grants"] = []map[string]any{
				origGrants[0],
				origGrants[1],
				{
					"catalog": readSessionTestCatalog, "target": "remote:events",
					"bucket": "example-remote", "prefix": "events/team_id=42/",
					"region": readSessionTestRegion, "actions": []string{"s3:GetObject"},
				},
				{
					"catalog": readSessionTestCatalog, "target": "remote:events",
					"bucket": "example-remote", "prefix": "events/team_id=43/",
					"region": readSessionTestRegion, "actions": []string{"s3:GetObject"},
				},
				{
					"catalog": readSessionTestCatalog, "target": "remote:imports",
					"bucket": "example-remote", "prefix": "imports/team_id=42/",
					"region": readSessionTestRegion, "actions": []string{"s3:GetObject"},
				},
				{
					"catalog": readSessionTestCatalog, "target": "remote:imports",
					"bucket": "example-remote", "prefix": "imports/team_id=43/",
					"region": readSessionTestRegion, "actions": []string{"s3:GetObject"},
				},
			}
		})

	base := "/v1/t/" + readSessionTestTenant + "/metadata/v1/catalogs/" + readSessionTestCatalog

	// Multi-team session lists team 42 ("reports"), team 43 ("other"), and org-scoped ("uncontained").
	w := scopedNamespaceCall(t, h, base+"/namespaces", multiWriteTok)
	if w.Code != http.StatusOK {
		t.Fatalf("multi-team list namespaces status=%d body=%s", w.Code, w.Body.String())
	}
	var nsList scopedNamespacesDTO
	if err := json.Unmarshal(w.Body.Bytes(), &nsList); err != nil {
		t.Fatal(err)
	}
	gotNames := make([]string, 0, len(nsList.Namespaces))
	for _, ns := range nsList.Namespaces {
		gotNames = append(gotNames, ns.Name)
	}
	if len(gotNames) != 3 || gotNames[0] != "other" || gotNames[1] != "reports" || gotNames[2] != "uncontained" {
		t.Fatalf("unexpected multi-team namespaces: %v", gotNames)
	}

	// Create org-scoped local schema, create table, commit data file under data/<schema>/, scan, and drop.
	w = scopedMutationCall(t, h, http.MethodPost, base+"/namespaces", multiWriteTok, createNamespaceReq{Name: "analytics"})
	if w.Code != http.StatusCreated {
		t.Fatalf("create analytics status=%d body=%s", w.Code, w.Body.String())
	}
	var createdNS scopedNamespaceDTO
	if err := json.Unmarshal(w.Body.Bytes(), &createdNS); err != nil || createdNS.Containment != nil {
		t.Fatalf("expected nil containment for org-scoped namespace: %+v err=%v", createdNS, err)
	}
	w = scopedMutationCall(t, h, http.MethodPost, base+"/namespaces/analytics/tables", multiWriteTok, createTableReq{
		Name: "events_agg", Columns: []createTableColumnReq{{Name: "id", Type: "long"}},
	})
	if w.Code != http.StatusCreated {
		t.Fatalf("create events_agg status=%d body=%s", w.Code, w.Body.String())
	}
	var tblDTO scopedTableDTO
	if err := json.Unmarshal(w.Body.Bytes(), &tblDTO); err != nil || tblDTO.Containment != nil {
		t.Fatalf("expected nil containment for org-scoped table: %+v err=%v", tblDTO, err)
	}
	w = scopedMutationCall(t, h, http.MethodPost, base+"/namespaces/analytics/tables/events_agg/commit", multiWriteTok, commitTableReq{
		TableUUID:      tblDTO.TableUUID,
		BaseSnapshotID: tblDTO.ReadSnapshotID,
		AddFiles:       []commitAddFileReq{{Path: "s3://example-customer/data/analytics/events_agg/part-1.parquet", RecordCount: 7, FileSizeBytes: 256}},
	})
	if w.Code != http.StatusOK {
		t.Fatalf("commit events_agg status=%d body=%s", w.Code, w.Body.String())
	}
	var commitResp commitTableResp
	if err := json.Unmarshal(w.Body.Bytes(), &commitResp); err != nil {
		t.Fatal(err)
	}
	w = scopedNamespaceCall(t, h, fmt.Sprintf("%s/namespaces/analytics/tables/events_agg/scan?snapshot=%d&table_uuid=%s", base, commitResp.SnapshotID, tblDTO.TableUUID), multiWriteTok)
	if w.Code != http.StatusOK {
		t.Fatalf("scan events_agg status=%d body=%s", w.Code, w.Body.String())
	}
	if w := scopedMutationCall(t, h, http.MethodDelete, base+"/namespaces/analytics/tables/events_agg", multiWriteTok, nil); w.Code != http.StatusOK {
		t.Fatalf("drop events_agg status=%d body=%s", w.Code, w.Body.String())
	}
	if w := scopedMutationCall(t, h, http.MethodDelete, base+"/namespaces/analytics", multiWriteTok, nil); w.Code != http.StatusOK {
		t.Fatalf("drop analytics status=%d body=%s", w.Code, w.Body.String())
	}
}

func TestScopedCommitOver1000LiveFilesAndPagedScan(t *testing.T) {
	f, s3fx, spy, _, tenant, srv := newScopedTableScanHarness(t)
	spy.denyManifest.Store(true)
	upgradeScopedMutationCatalog(t, tenant, true)
	h := srv.Handler()
	writeTok := scopedTableScanToken(t, f, s3fx, "42",
		"ASIAEXAMPLEALICE0099", "secret-w42-big", "session-w42-big", func(c map[string]any) {
			c["cat"] = map[string]any{readSessionTestCatalog: []string{"read", "write"}}
			c["prd"] = map[string]any{"team_id": map[string]string{"42": "write"}}
			grants := c["grants"].([]map[string]any)
			grants[0]["prefix"] = "tables/team_id=42/"
			grants[0]["actions"] = readSessionWriteActions
		})
	base := "/v1/t/" + readSessionTestTenant + "/metadata/v1/catalogs/" + readSessionTestCatalog

	w := scopedMutationCall(t, h, http.MethodPost, base+"/namespaces/reports/tables", writeTok, createTableReq{
		Name:    "big_table",
		Columns: []createTableColumnReq{{Name: "id", Type: "long"}},
	})
	if w.Code != http.StatusCreated {
		t.Fatalf("create big_table status=%d body=%s", w.Code, w.Body.String())
	}
	var tbl scopedTableDTO
	if err := json.Unmarshal(w.Body.Bytes(), &tbl); err != nil {
		t.Fatal(err)
	}

	// Commit 3 batches of 500 files (1,500 live files total > 1,000 page limit).
	snap := tbl.ReadSnapshotID
	fileIdx := 0
	for batch := 0; batch < 3; batch++ {
		addFiles := make([]commitAddFileReq, 500)
		for i := range addFiles {
			fileIdx++
			addFiles[i] = commitAddFileReq{
				Path:          fmt.Sprintf("s3://example-customer/tables/team_id=42/big-%04d.parquet", fileIdx),
				RecordCount:   10,
				FileSizeBytes: 128,
			}
		}
		w = scopedMutationCall(t, h, http.MethodPost, base+"/namespaces/reports/tables/big_table/commit", writeTok, commitTableReq{
			TableUUID:      tbl.TableUUID,
			BaseSnapshotID: snap,
			AddFiles:       addFiles,
		})
		if w.Code != http.StatusOK {
			t.Fatalf("batch %d commit status=%d body=%s", batch, w.Code, w.Body.String())
		}
		var cr commitTableResp
		if err := json.Unmarshal(w.Body.Bytes(), &cr); err != nil {
			t.Fatal(err)
		}
		snap = cr.SnapshotID
	}

	// Read all 1,500 files back via paged scoped scan.
	scanBase := fmt.Sprintf("%s/namespaces/reports/tables/big_table/scan?snapshot=%d&table_uuid=%s", base, snap, tbl.TableUUID)
	var total int
	var pages int
	after := ""
	for {
		path := scanBase
		if after != "" {
			path += "&after=" + after
		}
		w = scopedNamespaceCall(t, h, path, writeTok)
		if w.Code != http.StatusOK {
			t.Fatalf("scan page %d status=%d body=%s", pages, w.Code, w.Body.String())
		}
		var dto scopedScanDTO
		if err := json.Unmarshal(w.Body.Bytes(), &dto); err != nil {
			t.Fatal(err)
		}
		pages++
		total += len(dto.Files)
		if dto.NextAfter == "" {
			break
		}
		after = dto.NextAfter
		if pages > 5 {
			t.Fatalf("pagination did not terminate after %d pages", pages)
		}
	}
	if pages != 2 || total != 1500 {
		t.Fatalf("got pages=%d total=%d, want pages=2 total=1500", pages, total)
	}
}
