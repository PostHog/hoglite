package hoglite

import (
	"encoding/json"
	"net/http"
	"strings"
	"testing"
)

func TestScopedCTASReplaceAlterTruncateViewsAndTotals(t *testing.T) {
	f, s3fx, spy, _, tenant, srv := newScopedTableScanHarness(t)
	spy.denyManifest.Store(true)
	upgradeScopedMutationCatalog(t, tenant, false)
	// Full catalog DDL includes meta.next_view_id.
	scopedNamespaceWrite(t, tenant, "add-next-view-id",
		Statement{SQL: `ALTER TABLE meta ADD COLUMN next_view_id INTEGER NOT NULL DEFAULT 1`},
	)

	h := srv.Handler()
	base := "/v1/t/" + readSessionTestTenant + "/metadata/v1/catalogs/" + readSessionTestCatalog

	readOnlyTok := scopedTableScanToken(t, f, s3fx, "42",
		"ASIAEXAMPLEALICE0030", "secret-ro-t1", "session-ro-t1", nil)
	writeTok := scopedTableScanToken(t, f, s3fx, "42",
		"ASIAEXAMPLEALICE0031", "secret-w-t1", "session-w-t1", func(c map[string]any) {
			c["cat"] = map[string]any{readSessionTestCatalog: []string{"read", "write"}}
			c["prd"] = map[string]any{"team_id": map[string]string{"42": "write"}}
			grants := c["grants"].([]map[string]any)
			grants[0]["prefix"] = "tables/team_id=42/"
			grants[0]["actions"] = readSessionWriteActions
		})

	// 1. Atomic CTAS with initial files + table totals verification.
	file1 := "s3://example-customer/tables/team_id=42/ctas-part-1.parquet"
	file2 := "s3://example-customer/tables/team_id=42/ctas-part-2.parquet"
	w := scopedMutationCall(t, h, http.MethodPost, base+"/namespaces/reports/tables", writeTok, createTableReq{
		Name: "orders",
		Columns: []createTableColumnReq{
			{Name: "id", Type: "int"},
			{Name: "amount", Type: "float"},
			{Name: "note", Type: "string"},
		},
		AddFiles: []commitAddFileReq{
			{Path: file1, RecordCount: 100, FileSizeBytes: 2048},
			{Path: file2, RecordCount: 250, FileSizeBytes: 4096},
		},
	})
	if w.Code != http.StatusCreated {
		t.Fatalf("CTAS create status=%d body=%s", w.Code, w.Body.String())
	}
	var created scopedTableDTO
	if err := json.Unmarshal(w.Body.Bytes(), &created); err != nil {
		t.Fatal(err)
	}
	if created.RecordCount == nil || *created.RecordCount != 350 ||
		created.FileCount == nil || *created.FileCount != 2 ||
		created.FileSizeBytes == nil || *created.FileSizeBytes != 6144 {
		t.Fatalf("unexpected CTAS totals: %+v", created)
	}

	// GET with ?totals=true returns totals; GET without omits them.
	wTotals := scopedNamespaceCall(t, h, base+"/namespaces/reports/tables/orders?totals=true", readOnlyTok)
	if wTotals.Code != http.StatusOK {
		t.Fatalf("GET totals=true status=%d body=%s", wTotals.Code, wTotals.Body.String())
	}
	var gotTotals scopedTableDTO
	if err := json.Unmarshal(wTotals.Body.Bytes(), &gotTotals); err != nil {
		t.Fatal(err)
	}
	if gotTotals.RecordCount == nil || *gotTotals.RecordCount != 350 ||
		gotTotals.DeleteCount == nil || *gotTotals.DeleteCount != 0 {
		t.Fatalf("unexpected GET totals=true: %+v", gotTotals)
	}

	// Out-of-grant path on CTAS is refused (403).
	wBadGrant := scopedMutationCall(t, h, http.MethodPost, base+"/namespaces/reports/tables", writeTok, createTableReq{
		Name:     "bad_grant",
		Columns:  []createTableColumnReq{{Name: "id", Type: "long"}},
		AddFiles: []commitAddFileReq{{Path: "s3://example-customer/tables/team_id=99/x.parquet", RecordCount: 1, FileSizeBytes: 10}},
	})
	scopedNamespaceWantCode(t, wBadGrant, http.StatusForbidden, "forbidden")

	// 2. CREATE OR REPLACE TABLE (guarded mismatch -> 409; guarded match -> 201 with new UUID and files).
	file3 := "s3://example-customer/tables/team_id=42/replaced-part-1.parquet"
	wBadReplace := scopedMutationCall(t, h, http.MethodPost, base+"/namespaces/reports/tables", writeTok, createTableReq{
		Name:              "orders",
		Columns:           []createTableColumnReq{{Name: "id", Type: "int"}},
		Replace:           true,
		ExpectedTableUUID: "00000000-0000-4000-8000-000000000000",
	})
	scopedNamespaceWantCode(t, wBadReplace, http.StatusConflict, "conflict")

	wReplace := scopedMutationCall(t, h, http.MethodPost, base+"/namespaces/reports/tables", writeTok, createTableReq{
		Name: "orders",
		Columns: []createTableColumnReq{
			{Name: "id", Type: "int"},
			{Name: "amount", Type: "float"},
			{Name: "note", Type: "string"},
		},
		Replace:           true,
		ExpectedTableUUID: created.TableUUID,
		AddFiles:          []commitAddFileReq{{Path: file3, RecordCount: 42, FileSizeBytes: 512}},
	})
	if wReplace.Code != http.StatusCreated {
		t.Fatalf("CREATE OR REPLACE status=%d body=%s", wReplace.Code, wReplace.Body.String())
	}
	var replaced scopedTableDTO
	if err := json.Unmarshal(wReplace.Body.Bytes(), &replaced); err != nil {
		t.Fatal(err)
	}
	if replaced.TableUUID == created.TableUUID || *replaced.RecordCount != 42 {
		t.Fatalf("unexpected replaced table: %+v", replaced)
	}

	// 3. ALTER TABLE: add_column, rename_column, set_column_type, drop_column, rename_table.
	wROAlter := scopedMutationCall(t, h, http.MethodPost, base+"/namespaces/reports/tables/orders/alter", readOnlyTok, alterTableReq{
		TableUUID: replaced.TableUUID,
		Op:        "add_column",
		Column:    &createTableColumnReq{Name: "extra", Type: "long"},
	})
	scopedNamespaceWantCode(t, wROAlter, http.StatusForbidden, "forbidden")

	wAddCol := scopedMutationCall(t, h, http.MethodPost, base+"/namespaces/reports/tables/orders/alter", writeTok, alterTableReq{
		TableUUID: replaced.TableUUID,
		Op:        "add_column",
		Column:    &createTableColumnReq{Name: "extra", Type: "long"},
	})
	if wAddCol.Code != http.StatusOK {
		t.Fatalf("add_column status=%d body=%s", wAddCol.Code, wAddCol.Body.String())
	}
	var afterAdd scopedTableDTO
	if err := json.Unmarshal(wAddCol.Body.Bytes(), &afterAdd); err != nil {
		t.Fatal(err)
	}
	if len(afterAdd.Columns) != 4 || afterAdd.Columns[3].Name != "extra" {
		t.Fatalf("unexpected columns after add: %+v", afterAdd.Columns)
	}

	wRenCol := scopedMutationCall(t, h, http.MethodPost, base+"/namespaces/reports/tables/orders/alter", writeTok, alterTableReq{
		TableUUID: replaced.TableUUID,
		Op:        "rename_column",
		From:      "note",
		To:        "memo",
	})
	if wRenCol.Code != http.StatusOK {
		t.Fatalf("rename_column status=%d body=%s", wRenCol.Code, wRenCol.Body.String())
	}

	// Narrowing type change rejected (400); widening accepted (200).
	wNarrow := scopedMutationCall(t, h, http.MethodPost, base+"/namespaces/reports/tables/orders/alter", writeTok, alterTableReq{
		TableUUID: replaced.TableUUID,
		Op:        "set_column_type",
		Name:      "id",
		Type:      "int16",
	})
	scopedNamespaceWantCode(t, wNarrow, http.StatusBadRequest, "invalid_request")

	wWiden := scopedMutationCall(t, h, http.MethodPost, base+"/namespaces/reports/tables/orders/alter", writeTok, alterTableReq{
		TableUUID: replaced.TableUUID,
		Op:        "set_column_type",
		Name:      "id",
		Type:      "long",
	})
	if wWiden.Code != http.StatusOK {
		t.Fatalf("set_column_type status=%d body=%s", wWiden.Code, wWiden.Body.String())
	}

	wDropCol := scopedMutationCall(t, h, http.MethodPost, base+"/namespaces/reports/tables/orders/alter", writeTok, alterTableReq{
		TableUUID: replaced.TableUUID,
		Op:        "drop_column",
		Name:      "extra",
	})
	if wDropCol.Code != http.StatusOK {
		t.Fatalf("drop_column status=%d body=%s", wDropCol.Code, wDropCol.Body.String())
	}

	wRenTbl := scopedMutationCall(t, h, http.MethodPost, base+"/namespaces/reports/tables/orders/alter", writeTok, alterTableReq{
		TableUUID: replaced.TableUUID,
		Op:        "rename_table",
		NewName:   "orders_v2",
	})
	if wRenTbl.Code != http.StatusOK {
		t.Fatalf("rename_table status=%d body=%s", wRenTbl.Code, wRenTbl.Body.String())
	}
	var afterRen scopedTableDTO
	if err := json.Unmarshal(wRenTbl.Body.Bytes(), &afterRen); err != nil {
		t.Fatal(err)
	}
	if afterRen.Name != "orders_v2" || afterRen.TableUUID != replaced.TableUUID {
		t.Fatalf("unexpected renamed table: %+v", afterRen)
	}

	// 4. TRUNCATE TABLE resets totals and ends live files.
	wTrunc := scopedMutationCall(t, h, http.MethodPost, base+"/namespaces/reports/tables/orders_v2/truncate", writeTok, truncateTableReq{
		TableUUID: replaced.TableUUID,
	})
	if wTrunc.Code != http.StatusOK {
		t.Fatalf("truncate status=%d body=%s", wTrunc.Code, wTrunc.Body.String())
	}
	wAfterTrunc := scopedNamespaceCall(t, h, base+"/namespaces/reports/tables/orders_v2?totals=true", readOnlyTok)
	if wAfterTrunc.Code != http.StatusOK {
		t.Fatalf("GET after truncate status=%d", wAfterTrunc.Code)
	}
	var truncDTO scopedTableDTO
	if err := json.Unmarshal(wAfterTrunc.Body.Bytes(), &truncDTO); err != nil {
		t.Fatal(err)
	}
	if truncDTO.RecordCount == nil || *truncDTO.RecordCount != 0 || *truncDTO.FileCount != 0 {
		t.Fatalf("expected zero totals after truncate, got %+v", truncDTO)
	}

	// 5. Views CRUD: create, table collision, duplicate 409, replace, get, list, rename, drop.
	wROView := scopedMutationCall(t, h, http.MethodPost, base+"/namespaces/reports/views", readOnlyTok, createViewReq{
		Name: "v_orders", Dialect: "trino", SQL: `{"originalSql":"SELECT 1"}`,
	})
	scopedNamespaceWantCode(t, wROView, http.StatusForbidden, "forbidden")

	// Colliding with existing table returns 409.
	wViewTblColl := scopedMutationCall(t, h, http.MethodPost, base+"/namespaces/reports/views", writeTok, createViewReq{
		Name: "orders_v2", Dialect: "trino", SQL: `{"originalSql":"SELECT 1"}`,
	})
	scopedNamespaceWantCode(t, wViewTblColl, http.StatusConflict, "conflict")

	wViewCreate := scopedMutationCall(t, h, http.MethodPost, base+"/namespaces/reports/views", writeTok, createViewReq{
		Name: "v_orders", Dialect: "trino", SQL: `{"originalSql":"SELECT 1"}`,
	})
	if wViewCreate.Code != http.StatusCreated {
		t.Fatalf("create view status=%d body=%s", wViewCreate.Code, wViewCreate.Body.String())
	}
	// Duplicate without replace -> 409.
	wViewDup := scopedMutationCall(t, h, http.MethodPost, base+"/namespaces/reports/views", writeTok, createViewReq{
		Name: "v_orders", Dialect: "trino", SQL: `{"originalSql":"SELECT 2"}`,
	})
	scopedNamespaceWantCode(t, wViewDup, http.StatusConflict, "conflict")

	// Table colliding with live view -> 409.
	wTblViewColl := scopedMutationCall(t, h, http.MethodPost, base+"/namespaces/reports/tables", writeTok, createTableReq{
		Name: "v_orders", Columns: []createTableColumnReq{{Name: "id", Type: "long"}},
	})
	scopedNamespaceWantCode(t, wTblViewColl, http.StatusConflict, "conflict")

	// Replace view -> 201 with new SQL.
	wViewReplace := scopedMutationCall(t, h, http.MethodPost, base+"/namespaces/reports/views", writeTok, createViewReq{
		Name: "v_orders", Dialect: "trino", SQL: `{"originalSql":"SELECT 2"}`, Replace: true,
	})
	if wViewReplace.Code != http.StatusCreated {
		t.Fatalf("replace view status=%d body=%s", wViewReplace.Code, wViewReplace.Body.String())
	}

	// Read & list views with read-only token.
	wViewGet := scopedNamespaceCall(t, h, base+"/namespaces/reports/views/v_orders", readOnlyTok)
	if wViewGet.Code != http.StatusOK {
		t.Fatalf("get view status=%d body=%s", wViewGet.Code, wViewGet.Body.String())
	}
	var gotView scopedViewItemDTO
	if err := json.Unmarshal(wViewGet.Body.Bytes(), &gotView); err != nil {
		t.Fatal(err)
	}
	if gotView.SQL != `{"originalSql":"SELECT 2"}` || gotView.Dialect != "trino" {
		t.Fatalf("unexpected view: %+v", gotView)
	}

	wViewList := scopedNamespaceCall(t, h, base+"/namespaces/reports/views", readOnlyTok)
	if wViewList.Code != http.StatusOK {
		t.Fatalf("list views status=%d body=%s", wViewList.Code, wViewList.Body.String())
	}
	var listedViews scopedViewsDTO
	if err := json.Unmarshal(wViewList.Body.Bytes(), &listedViews); err != nil {
		t.Fatal(err)
	}
	if len(listedViews.Views) != 1 || listedViews.Views[0].Name != "v_orders" {
		t.Fatalf("unexpected listed views: %+v", listedViews)
	}

	// Rename view.
	wViewRen := scopedMutationCall(t, h, http.MethodPost, base+"/namespaces/reports/views/v_orders/rename", writeTok, renameViewReq{
		NewName: "v_orders_renamed",
	})
	if wViewRen.Code != http.StatusOK {
		t.Fatalf("rename view status=%d body=%s", wViewRen.Code, wViewRen.Body.String())
	}
	var renamedView scopedViewItemDTO
	if err := json.Unmarshal(wViewRen.Body.Bytes(), &renamedView); err != nil {
		t.Fatal(err)
	}
	if renamedView.Name != "v_orders_renamed" || renamedView.SQL != `{"originalSql":"SELECT 2"}` {
		t.Fatalf("unexpected renamed view: %+v", renamedView)
	}

	// Drop view with UUID fence.
	wViewDrop := scopedMutationCall(t, h, http.MethodDelete, base+"/namespaces/reports/views/v_orders_renamed?view_uuid="+renamedView.ViewUUID, writeTok, nil)
	if wViewDrop.Code != http.StatusOK {
		t.Fatalf("drop view status=%d body=%s", wViewDrop.Code, wViewDrop.Body.String())
	}
	scopedNamespaceWantCode(t, scopedNamespaceCall(t, h, base+"/namespaces/reports/views/v_orders_renamed", readOnlyTok), http.StatusNotFound, "not_found")
}

func TestScopedTier1ReviewHardening(t *testing.T) {
	f, s3fx, spy, _, tenant, srv := newScopedTableScanHarness(t)
	spy.denyManifest.Store(true)
	upgradeScopedMutationCatalog(t, tenant, false)
	scopedNamespaceWrite(t, tenant, "add-next-view-id",
		Statement{SQL: `ALTER TABLE meta ADD COLUMN next_view_id INTEGER NOT NULL DEFAULT 1`},
	)

	h := srv.Handler()
	base := "/v1/t/" + readSessionTestTenant + "/metadata/v1/catalogs/" + readSessionTestCatalog

	readOnlyTok := scopedTableScanToken(t, f, s3fx, "42",
		"ASIAEXAMPLEALICE0040", "secret-ro-t2", "session-ro-t2", nil)
	writeTok := scopedTableScanToken(t, f, s3fx, "42",
		"ASIAEXAMPLEALICE0041", "secret-w-t2", "session-w-t2", func(c map[string]any) {
			c["cat"] = map[string]any{readSessionTestCatalog: []string{"read", "write"}}
			c["prd"] = map[string]any{"team_id": map[string]string{"42": "write"}}
			grants := c["grants"].([]map[string]any)
			grants[0]["prefix"] = "tables/team_id=42/"
			grants[0]["actions"] = readSessionWriteActions
		})

	// 1. Out-of-grant file or DV refuses GET ?totals=true with 403 without leaking counts or paths.
	wTbl := scopedMutationCall(t, h, http.MethodPost, base+"/namespaces/reports/tables", writeTok, createTableReq{
		Name:    "grant_totals",
		Columns: []createTableColumnReq{{Name: "id", Type: "long"}},
		AddFiles: []commitAddFileReq{
			{Path: "s3://example-customer/tables/team_id=42/ok.parquet", RecordCount: 50, FileSizeBytes: 1024},
		},
	})
	if wTbl.Code != http.StatusCreated {
		t.Fatalf("create grant_totals status=%d body=%s", wTbl.Code, wTbl.Body.String())
	}
	var grantTbl scopedTableDTO
	if err := json.Unmarshal(wTbl.Body.Bytes(), &grantTbl); err != nil {
		t.Fatal(err)
	}
	// Inject an out-of-grant data file directly into SQLite and assert ?totals=true returns 403.
	scopedNamespaceWrite(t, tenant, "inject-out-of-grant-file",
		Statement{
			SQL: `INSERT INTO files(id, table_id, begin_snapshot, end_snapshot, record_count, file_size_bytes, footer_size, row_id_start, stats_state, file_format, path)
VALUES (9001, ?, 1, NULL, 777, 4096, NULL, 50, 'none', 'parquet', 's3://example-customer/tables/team_id=99/secret.parquet')`,
			Args: []any{grantTbl.TableID},
		},
	)
	wDeniedTotals := scopedNamespaceCall(t, h, base+"/namespaces/reports/tables/grant_totals?totals=true", readOnlyTok)
	scopedNamespaceWantCode(t, wDeniedTotals, http.StatusForbidden, "forbidden")
	if strings.Contains(wDeniedTotals.Body.String(), "secret.parquet") || strings.Contains(wDeniedTotals.Body.String(), "777") {
		t.Fatalf("denied totals leaked internal details: %s", wDeniedTotals.Body.String())
	}
	// Remove out-of-grant data file and inject an out-of-grant deletion vector instead.
	scopedNamespaceWrite(t, tenant, "swap-to-out-of-grant-dv",
		Statement{SQL: `DELETE FROM files WHERE id = 9001`},
		Statement{
			SQL: `INSERT INTO dvs(data_file_id, table_id, delete_file_id, path, epoch, file_size_bytes, begin_snapshot, end_snapshot, delete_count)
SELECT id, ?, 9002, 's3://example-customer/tables/team_id=99/secret.puffin', 1, 64, 1, NULL, 5
FROM files WHERE table_id = ? AND end_snapshot IS NULL LIMIT 1`,
			Args: []any{grantTbl.TableID, grantTbl.TableID},
		},
	)
	wDeniedDVTotals := scopedNamespaceCall(t, h, base+"/namespaces/reports/tables/grant_totals?totals=true", readOnlyTok)
	scopedNamespaceWantCode(t, wDeniedDVTotals, http.StatusForbidden, "forbidden")
	// Plain GET without ?totals=true still returns metadata without totals.
	wPlainGet := scopedNamespaceCall(t, h, base+"/namespaces/reports/tables/grant_totals", readOnlyTok)
	if wPlainGet.Code != http.StatusOK {
		t.Fatalf("plain GET status=%d body=%s", wPlainGet.Code, wPlainGet.Body.String())
	}

	// 2. Dropping a nested struct column closes descendant column versions so subsequent GET succeeds.
	wNested := scopedMutationCall(t, h, http.MethodPost, base+"/namespaces/reports/tables", writeTok, createTableReq{
		Name: "nested_drop",
		Columns: []createTableColumnReq{
			{Name: "id", Type: "long"},
			{Name: "meta", Type: "string"},
		},
	})
	if wNested.Code != http.StatusCreated {
		t.Fatalf("create nested_drop status=%d body=%s", wNested.Code, wNested.Body.String())
	}
	var nestedTbl scopedTableDTO
	if err := json.Unmarshal(wNested.Body.Bytes(), &nestedTbl); err != nil {
		t.Fatal(err)
	}
	// Promote "meta" to a struct with nested child and grandchild columns.
	scopedNamespaceWrite(t, tenant, "seed-nested-children",
		Statement{
			SQL:  `UPDATE columns SET type = 'struct' WHERE table_id = ? AND name = 'meta' AND end_snapshot IS NULL`,
			Args: []any{nestedTbl.TableID},
		},
		Statement{
			SQL: `INSERT INTO columns(table_id, field_id, parent_field_id, ordinal, name, type, type_params_json, nullable, comment, begin_snapshot, end_snapshot)
SELECT ?, 100, field_id, 0, 'a', 'struct', NULL, 1, NULL, begin_snapshot, NULL
FROM columns WHERE table_id = ? AND name = 'meta' AND end_snapshot IS NULL LIMIT 1`,
			Args: []any{nestedTbl.TableID, nestedTbl.TableID},
		},
		Statement{
			SQL: `INSERT INTO columns(table_id, field_id, parent_field_id, ordinal, name, type, type_params_json, nullable, comment, begin_snapshot, end_snapshot)
SELECT ?, 101, 100, 0, 'leaf', 'string', NULL, 1, NULL, begin_snapshot, NULL
FROM columns WHERE table_id = ? AND name = 'meta' AND end_snapshot IS NULL LIMIT 1`,
			Args: []any{nestedTbl.TableID, nestedTbl.TableID},
		},
	)
	wDropStruct := scopedMutationCall(t, h, http.MethodPost, base+"/namespaces/reports/tables/nested_drop/alter", writeTok, alterTableReq{
		TableUUID: nestedTbl.TableUUID,
		Op:        "drop_column",
		Name:      "meta",
	})
	if wDropStruct.Code != http.StatusOK {
		t.Fatalf("drop nested column status=%d body=%s", wDropStruct.Code, wDropStruct.Body.String())
	}
	var afterDrop scopedTableDTO
	if err := json.Unmarshal(wDropStruct.Body.Bytes(), &afterDrop); err != nil {
		t.Fatal(err)
	}
	if len(afterDrop.Columns) != 1 || afterDrop.Columns[0].Name != "id" {
		t.Fatalf("expected only id column remaining after nested drop, got %+v", afterDrop.Columns)
	}
	wGetAfterDrop := scopedNamespaceCall(t, h, base+"/namespaces/reports/tables/nested_drop", readOnlyTok)
	if wGetAfterDrop.Code != http.StatusOK {
		t.Fatalf("GET after nested drop status=%d body=%s", wGetAfterDrop.Code, wGetAfterDrop.Body.String())
	}

	// 3. Case-insensitive _hog reserved prefix rejected on add_column and rename_column.
	wReservedAdd := scopedMutationCall(t, h, http.MethodPost, base+"/namespaces/reports/tables/nested_drop/alter", writeTok, alterTableReq{
		TableUUID: nestedTbl.TableUUID,
		Op:        "add_column",
		Column:    &createTableColumnReq{Name: "_HOG_internal", Type: "string"},
	})
	scopedNamespaceWantCode(t, wReservedAdd, http.StatusBadRequest, "invalid_request")
	wReservedRen := scopedMutationCall(t, h, http.MethodPost, base+"/namespaces/reports/tables/nested_drop/alter", writeTok, alterTableReq{
		TableUUID: nestedTbl.TableUUID,
		Op:        "rename_column",
		From:      "id",
		To:        "_Hog_id",
	})
	scopedNamespaceWantCode(t, wReservedRen, http.StatusBadRequest, "invalid_request")

	// 4. View JSON-escaped size limit checked before commit (existing view preserved on replace).
	wBaseView := scopedMutationCall(t, h, http.MethodPost, base+"/namespaces/reports/views", writeTok, createViewReq{
		Name: "v_fenced", Dialect: "trino", SQL: `{"originalSql":"SELECT 1"}`,
	})
	if wBaseView.Code != http.StatusCreated {
		t.Fatalf("create v_fenced status=%d body=%s", wBaseView.Code, wBaseView.Body.String())
	}
	var baseView scopedViewItemDTO
	if err := json.Unmarshal(wBaseView.Body.Bytes(), &baseView); err != nil {
		t.Fatal(err)
	}
	// Each '<' expands to 6 bytes (\u003c) in Go encoding/json, so 50 KiB raw -> ~300 KiB > 256 KiB.
	hugeEscapedSQL := strings.Repeat("<", 50<<10)
	wTooBig := scopedMutationCall(t, h, http.MethodPost, base+"/namespaces/reports/views", writeTok, createViewReq{
		Name: "v_fenced", Dialect: "trino", SQL: hugeEscapedSQL, Replace: true,
	})
	scopedNamespaceWantCode(t, wTooBig, http.StatusBadRequest, "invalid_request")
	// Original view must remain intact.
	wCheckIntact := scopedNamespaceCall(t, h, base+"/namespaces/reports/views/v_fenced", readOnlyTok)
	if wCheckIntact.Code != http.StatusOK || !strings.Contains(wCheckIntact.Body.String(), "SELECT 1") {
		t.Fatalf("existing view clobbered by oversized replace: status=%d body=%s", wCheckIntact.Code, wCheckIntact.Body.String())
	}

	// 5. View replacement fencing: expected_view_uuid and expected_dialect.
	// Wrong UUID -> 409.
	wWrongUUID := scopedMutationCall(t, h, http.MethodPost, base+"/namespaces/reports/views", writeTok, createViewReq{
		Name:             "v_fenced",
		Dialect:          "trino",
		SQL:              `{"originalSql":"SELECT 2"}`,
		Replace:          true,
		ExpectedViewUUID: "00000000-0000-4000-8000-000000000000",
	})
	scopedNamespaceWantCode(t, wWrongUUID, http.StatusConflict, "conflict")
	// Matching UUID + matching dialect -> 201.
	wRightUUID := scopedMutationCall(t, h, http.MethodPost, base+"/namespaces/reports/views", writeTok, createViewReq{
		Name:             "v_fenced",
		Dialect:          "trino",
		SQL:              `{"originalSql":"SELECT 2"}`,
		Replace:          true,
		ExpectedViewUUID: baseView.ViewUUID,
		ExpectedDialect:  "trino",
	})
	if wRightUUID.Code != http.StatusCreated {
		t.Fatalf("fenced replace status=%d body=%s", wRightUUID.Code, wRightUUID.Body.String())
	}
	// Create a DuckDB view and verify Trino expected_dialect cannot overwrite it (409).
	wDuck := scopedMutationCall(t, h, http.MethodPost, base+"/namespaces/reports/views", writeTok, createViewReq{
		Name: "v_duck", Dialect: "duckdb", SQL: "SELECT 42",
	})
	if wDuck.Code != http.StatusCreated {
		t.Fatalf("create duckdb view status=%d body=%s", wDuck.Code, wDuck.Body.String())
	}
	wForeignOverwrite := scopedMutationCall(t, h, http.MethodPost, base+"/namespaces/reports/views", writeTok, createViewReq{
		Name:            "v_duck",
		Dialect:         "trino",
		SQL:             `{"originalSql":"SELECT 99"}`,
		Replace:         true,
		ExpectedDialect: "trino",
	})
	scopedNamespaceWantCode(t, wForeignOverwrite, http.StatusConflict, "conflict")
}
