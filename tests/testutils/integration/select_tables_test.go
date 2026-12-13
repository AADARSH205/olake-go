package integration

import (
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/datazip-inc/olake/tests/testutils"
)

// settingsHandler writes a streams v1 template with one stream per table and returns a handler
// with two tables, each with its own partition regex, filter config, excluded column and cursor.
func settingsHandler(t *testing.T) *TestHandler {
	t.Helper()
	dir := t.TempDir()
	tmpl := `{"selected_streams":{"ns":[{"partition_regex":"${partition_regex:-}","stream_name":"test_table_olake_${table}_${suite}","filter_config":"${filter_config}","normalization":"${normalization}","selected_columns":{"columns":"${selected_columns}","sync_new_columns":true}}]},"streams":[{"stream":{"name":"test_table_olake_${table}_${suite}","namespace":"ns","sync_mode":"${sync_mode:-cdc}","cursor_field":"${cursor_field}","selectable_columns":["id","x","y"]}}]}`
	if err := os.WriteFile(filepath.Join(dir, "streams.template.json"), []byte(tmpl), 0o600); err != nil {
		t.Fatal(err)
	}
	cfg := &testutils.TestConfig{Driver: "postgres", Suite: "s", Namespace: "ns", StreamsV1: true, TestWorkingDir: dir}
	filter := `{"logical_operator":"And","conditions":[]}`
	cfg.Tables = map[string]*testutils.TableSpec{
		"postgres": {ExpectedData: rowOf("a"),
			StreamSettings: testutils.StreamSettings{PartitionRegex: "/{id,identity}", FilterConfig: filter, ExcludedColumns: []string{"x"}, CursorField: "id"}},
		"events": {ExpectedData: rowOf("b"),
			StreamSettings: testutils.StreamSettings{PartitionRegex: "/{id,bucket[4]}", ExcludedColumns: []string{"y"}, CursorField: "x:id"}},
	}
	return &TestHandler{TestConfig: cfg}
}

// selectedEntries reads the working catalog's selected entries, keyed by stream name.
func selectedEntries(t *testing.T, th *TestHandler) map[string]map[string]interface{} {
	t.Helper()
	doc, err := th.Catalog().Read()
	if err != nil {
		t.Fatal(err)
	}
	byName := map[string]map[string]interface{}{}
	for _, raw := range doc["selected_streams"].(map[string]interface{})["ns"].([]interface{}) {
		entry := raw.(map[string]interface{})
		byName[entry["stream_name"].(string)] = entry
	}
	return byName
}

func columnsOf(entry map[string]interface{}) []interface{} {
	return entry["selected_columns"].(map[string]interface{})["columns"].([]interface{})
}

// ResetCatalog renders every table with its own settings: partition regex, filter config,
// normalization on and its own excluded columns.
func TestResetCatalogUsesEveryTablesSettings(t *testing.T) {
	th := settingsHandler(t)
	th.ResetCatalog(t, "cdc", false)
	byName := selectedEntries(t, th)
	if len(byName) != 2 {
		t.Fatalf("selected_streams = %v, want one entry per table", byName)
	}
	postgres, events := byName["test_table_olake_postgres_s"], byName["test_table_olake_events_s"]
	if postgres["partition_regex"] != "/{id,identity}" || events["partition_regex"] != "/{id,bucket[4]}" {
		t.Errorf("partition regexes = %v / %v, want each table's own", postgres["partition_regex"], events["partition_regex"])
	}
	if _, ok := postgres["filter_config"].(map[string]interface{}); !ok {
		t.Errorf("postgres filter_config = %v, want its filter", postgres["filter_config"])
	}
	if _, has := events["filter_config"]; has {
		t.Errorf("events sets no filter, so filter_config must be left out, got %v", events["filter_config"])
	}
	if postgres["normalization"] != true || events["normalization"] != true {
		t.Errorf("normalization must be on for every table")
	}
	if got := columnsOf(postgres); len(got) != 2 || got[0] != "id" || got[1] != "y" {
		t.Errorf("postgres columns = %v, want [id y]", got)
	}
	if got := columnsOf(events); len(got) != 2 || got[0] != "id" || got[1] != "x" {
		t.Errorf("events columns = %v, want [id x]", got)
	}
}

// An unpartitioned render drops every table's partition regex and filter config and keeps its
// excluded columns.
func TestUnpartitionedRenderKeepsOnlyExcludedColumns(t *testing.T) {
	th := settingsHandler(t)
	th.ResetCatalog(t, "cdc", true)
	for name, entry := range selectedEntries(t, th) {
		if entry["partition_regex"] != "" {
			t.Errorf("%s partition_regex = %v, want none", name, entry["partition_regex"])
		}
		if _, has := entry["filter_config"]; has {
			t.Errorf("%s filter_config = %v, want none", name, entry["filter_config"])
		}
		if got := columnsOf(entry); len(got) != 2 {
			t.Errorf("%s columns = %v, want its excluded column left out", name, got)
		}
	}
}

// ResetCatalog renders every stream in the sync mode it is given; only an incremental stream gets
// its table's cursor, and any other stream has no cursor_field.
func TestResetCatalogRendersSyncModeAndCursor(t *testing.T) {
	for _, tc := range []struct {
		syncMode string
		cursors  map[string]interface{} // stream name to its cursor_field; nil when the render leaves it out
	}{
		{"incremental", map[string]interface{}{"test_table_olake_postgres_s": "id", "test_table_olake_events_s": "x:id"}},
		{"strict_cdc", map[string]interface{}{"test_table_olake_postgres_s": nil, "test_table_olake_events_s": nil}},
	} {
		t.Run(tc.syncMode, func(t *testing.T) {
			th := settingsHandler(t)
			th.ResetCatalog(t, tc.syncMode, false)
			doc, err := th.Catalog().Read()
			if err != nil {
				t.Fatal(err)
			}
			streams := doc["streams"].([]interface{})
			if len(streams) != len(tc.cursors) {
				t.Fatalf("streams = %v, want one per table", streams)
			}
			for _, raw := range streams {
				stream := raw.(map[string]interface{})["stream"].(map[string]interface{})
				name := stream["name"].(string)
				if stream["sync_mode"] != tc.syncMode {
					t.Errorf("%s sync_mode = %v, want %s", name, stream["sync_mode"], tc.syncMode)
				}
				if stream["cursor_field"] != tc.cursors[name] {
					t.Errorf("%s cursor_field = %v, want %v", name, stream["cursor_field"], tc.cursors[name])
				}
			}
		})
	}
}

// ResetCatalog keeps only the handler's tables selected: a stream the template also selects (like
// MSSQL's systranschemas) is left out of selected_streams, under streams v1 and v2, and stays
// listed in streams.
func TestResetCatalogSelectsOnlyTheHandlersTables(t *testing.T) {
	selected := `{"partition_regex":"","stream_name":"test_table_olake_${table}_${suite}","sync_mode":"${sync_mode:-cdc}"},{"partition_regex":"","stream_name":"systranschemas","sync_mode":"cdc"}`
	streams := `[{"stream":{"name":"test_table_olake_${table}_${suite}","namespace":"ns","selectable_columns":["id"]}},{"stream":{"name":"systranschemas","namespace":"ns","selectable_columns":["id"]}}]`
	for _, streamsV1 := range []bool{true, false} {
		t.Run(fmt.Sprintf("streams_v1=%t", streamsV1), func(t *testing.T) {
			dir := t.TempDir()
			files := map[string]string{
				"available_streams.template.json": `{"streams":` + streams + `}`,
				"selected_streams.template.json":  `{"ns":[` + selected + `]}`,
			}
			if streamsV1 {
				files = map[string]string{"streams.template.json": `{"selected_streams":{"ns":[` + selected + `]},"streams":` + streams + `}`}
			}
			for name, body := range files {
				if err := os.WriteFile(filepath.Join(dir, name), []byte(body), 0o600); err != nil {
					t.Fatal(err)
				}
			}
			cfg := &testutils.TestConfig{Driver: "mssql", Suite: "s", Namespace: "ns", StreamsV1: streamsV1, TestWorkingDir: dir}
			cfg.Tables = map[string]*testutils.TableSpec{"mssql": {ExpectedData: rowOf("a")}}
			th := &TestHandler{TestConfig: cfg}

			th.ResetCatalog(t, "cdc", false)

			doc, err := th.Catalog().Read()
			if err != nil {
				t.Fatal(err)
			}
			if got := selectedEntries(t, th); len(got) != 1 || got["test_table_olake_mssql_s"] == nil {
				t.Errorf("selected streams = %v, want only test_table_olake_mssql_s", got)
			}
			if testutils.AvailableStreamEntry(doc, "ns", "systranschemas") == nil {
				t.Errorf("systranschemas must stay listed in streams")
			}
		})
	}
}
