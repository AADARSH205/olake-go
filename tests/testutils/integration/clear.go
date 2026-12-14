package integration

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"os"
	"slices"
	"strings"
	"testing"

	"github.com/apache/spark-connect-go/v35/spark/sql"
	"github.com/datazip-inc/olake/tests/testutils"
	"github.com/datazip-inc/olake/tests/testutils/require"
)

// The clear-destination check runs the clear-destination command at the end of a scenario, when the syncs of the
// scenario have left tables in the destination and their state in state.json. It needs no sync of its own.
//
// It selects the first of the handler's tables alone, runs the command, and checks:
//
//  1. the command exits 0;
//  2. Iceberg: the cleared table is no longer in the catalog;
//  3. Parquet: nothing is left under the cleared table's folder (data files, metadata.json, staged files);
//  4. the cleared table has no state left in state.json;
//  5. every other table holds exactly what it held before: the same rows and snapshots in Iceberg, the same objects
//     in Parquet;
//  6. state.json is what it was before, without the cleared table, and nothing else changed: the global position and
//     the state of every other table are the same.
//
// Before the command it requires every table to be in the destination and to have state, so that no check passes
// because there was nothing to clear or nothing to keep. Checks 5 and 6 need a suite with more than one table.
//
// It does not check that an Iceberg table's files are deleted from the bucket: the Java writer drops the table from
// the catalog without purging its files (IcebergUtil.dropIcebergTable calls dropTable(tableID, false)).

// stateFile is the part of state.json that names the streams with state: the streams the global state belongs to,
// and the streams that hold a state of their own. A stream is named "namespace.stream" in the first and by its two
// fields in the second.
type stateFile struct {
	Global *struct {
		Streams []string `json:"streams"`
	} `json:"global"`
	Streams []struct {
		Stream    string `json:"stream"`
		Namespace string `json:"namespace"`
	} `json:"streams"`
}

// readStateFile reads the handler's state.json as it is.
func (th *TestHandler) readStateFile(t *testing.T) []byte {
	t.Helper()
	path := th.GetFilePath("state.json")
	raw, err := os.ReadFile(path)
	require.NoError(t, err, "failed to read %s", path)
	return raw
}

// streamID is the name a table's stream has in the state file: "namespace.stream", with the stream name in the case
// the source's catalog stores it in (upper case for some sources, see testutils.NormalizeStreamName).
func (th *TestHandler) streamID(tableName string) string {
	streamName := testutils.NormalizeStreamName(th.Driver, tableName)
	return th.Namespace + "." + streamName
}

// streamsWithState are the tables of names that have state in the state file raw: listed under the global state, or
// holding a state of their own. It is sorted.
func (th *TestHandler) streamsWithState(raw []byte, names []string) ([]string, error) {
	var state stateFile
	if err := json.Unmarshal(raw, &state); err != nil {
		return nil, fmt.Errorf("failed to parse the state file: %s", err)
	}
	held := map[string]bool{}
	if state.Global != nil {
		for _, streamID := range state.Global.Streams {
			held[streamID] = true
		}
	}
	for _, stream := range state.Streams {
		streamID := stream.Namespace + "." + stream.Stream
		held[streamID] = true
	}
	var found []string
	for _, name := range names {
		streamID := th.streamID(name)
		if held[streamID] {
			found = append(found, name)
		}
	}
	slices.Sort(found)
	return found, nil
}

// canonicalState is the state file raw in a form two state files can be compared in, without the stream
// withoutStreamID ("namespace.stream"; empty removes none): the stream list of the global state sorted, the streams
// keyed by "namespace.stream" (a stream with an empty state is left out, as the state file leaves it out when it is
// written again), and every map written in key order. Numbers are kept as they are written, so a large position is
// not rounded.
func canonicalState(raw []byte, withoutStreamID string) (string, error) {
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.UseNumber()
	var state map[string]any
	if err := decoder.Decode(&state); err != nil {
		return "", fmt.Errorf("failed to parse the state file: %s", err)
	}

	if global, ok := state["global"].(map[string]any); ok {
		listed, _ := global["streams"].([]any)
		streamIDs := make([]string, 0, len(listed))
		for _, entry := range listed {
			streamID := fmt.Sprint(entry)
			if streamID != withoutStreamID {
				streamIDs = append(streamIDs, streamID)
			}
		}
		slices.Sort(streamIDs)
		global["streams"] = streamIDs
	}

	entries, _ := state["streams"].([]any)
	streams := make(map[string]any, len(entries))
	for _, entry := range entries {
		stream, ok := entry.(map[string]any)
		if !ok {
			return "", fmt.Errorf("a stream entry of the state file is not an object: %v", entry)
		}
		// a stream with an empty state holds none: the state file leaves such a stream out when it is written again
		ownState, _ := stream["state"].(map[string]any)
		streamID := fmt.Sprintf("%v.%v", stream["namespace"], stream["stream"])
		if streamID != withoutStreamID && len(ownState) > 0 {
			streams[streamID] = stream
		}
	}
	state["streams"] = streams

	canonical, err := json.MarshalIndent(state, "", "  ")
	if err != nil {
		return "", fmt.Errorf("failed to write the state file in its canonical form: %s", err)
	}
	return string(canonical), nil
}

// icebergTableExists reports whether the Iceberg table is in the catalog. It lists the tables and does not read the
// table, so a table the Spark session has cached is not reported after it was dropped.
func icebergTableExists(ctx context.Context, t *testing.T, spark sql.SparkSession, icebergDB, tableName string) bool {
	t.Helper()
	query := fmt.Sprintf("SHOW TABLES IN %s.%s LIKE '%s'", testutils.IcebergCatalog, icebergDB, tableName)
	frame, err := spark.Sql(ctx, query)
	require.NoError(t, err, "failed to list the Iceberg table %s", tableName)
	rows, err := frame.Collect(ctx)
	require.NoError(t, err, "failed to read the listing of the Iceberg table %s", tableName)
	return len(rows) > 0
}

// tableContents gives, for each table of names that is in the destination, a text that changes when the table's
// content changes. A table that is not in the destination has no entry.
//
//   - Iceberg: the table's row count and its number of snapshots, read after a refresh. A table that is not in the
//     catalog has no entry.
//   - Parquet: every object under the table's folder, with its size and its ETag. A folder with no object has no
//     entry.
func (th *TestHandler) tableContents(ctx context.Context, t *testing.T, destinationType string, names []string) map[string]string {
	t.Helper()
	contents := make(map[string]string, len(names))
	switch destinationType {
	case "iceberg":
		spark, err := testutils.SparkSession(ctx, t)
		require.NoError(t, err, "failed to connect to the Spark Connect server")
		for _, name := range names {
			if !icebergTableExists(ctx, t, spark, th.DestinationDB, name) {
				continue
			}
			fullTableName := dvFullTableName(th, name)
			refreshTable(ctx, t, spark, fullTableName)
			rowCount := countSpark(ctx, t, spark, "SELECT COUNT(*) AS cnt FROM "+fullTableName)
			snapshotCount := countSpark(ctx, t, spark, "SELECT COUNT(*) AS cnt FROM "+fullTableName+".snapshots")
			contents[name] = fmt.Sprintf("rows=%d snapshots=%d", rowCount, snapshotCount)
		}
	case "parquet":
		client, err := testutils.NewMinIOClient()
		require.NoError(t, err, "failed to connect to MinIO")
		for _, name := range names {
			objects, err := testutils.ListParquetTableObjects(ctx, client, th.DestinationDB, name)
			require.NoError(t, err, "failed to list the Parquet objects of %s", name)
			if len(objects) == 0 {
				continue
			}
			lines := make([]string, 0, len(objects))
			for _, object := range objects {
				line := fmt.Sprintf("%s size=%d etag=%s", object.Key, object.Size, object.ETag)
				lines = append(lines, line)
			}
			slices.Sort(lines)
			contents[name] = strings.Join(lines, "\n")
		}
	default:
		t.Fatalf("clear-destination check: unknown destination type %q", destinationType)
	}
	return contents
}

// verifyClearDestination runs the clear-destination check (see the top of this file) against the tables the scenario
// of destinationType ("iceberg" or "parquet") left in the destination.
func (th *TestHandler) verifyClearDestination(ctx context.Context, t *testing.T, destinationType string) {
	t.Helper()
	specs := th.TableSpecs()
	clearedSpec := specs[0]
	clearedName := th.TableName(clearedSpec.TableKey)
	clearedStreamID := th.streamID(clearedName)
	allNames := []string{clearedName}
	var keptNames []string
	for _, spec := range specs[1:] {
		keptName := th.TableName(spec.TableKey)
		keptNames = append(keptNames, keptName)
		allNames = append(allNames, keptName)
	}
	slices.Sort(allNames)

	// before: every table must be in the destination and have state, or the checks after the command prove nothing
	contentsBefore := th.tableContents(ctx, t, destinationType, allNames)
	for _, name := range allNames {
		_, present := contentsBefore[name]
		require.True(t, present, "the table %s must be in the %s destination before clear-destination runs", name, destinationType)
	}
	stateBefore := th.readStateFile(t)
	withStateBefore, err := th.streamsWithState(stateBefore, allNames)
	require.NoError(t, err)
	require.Equal(t, allNames, withStateBefore, "every table must have state before clear-destination runs")

	// select the one table alone: clear-destination clears the selected streams
	clearedSpecs := []testutils.TableSpec{clearedSpec}
	require.NoError(t, th.SelectTablesWith(clearedSpecs, false, destinationType), "failed to select the table to clear")

	// 1. the command exits 0
	destinationFile := th.destinationFile(destinationType)
	args := testutils.ClearDestinationArgs(th.TestConfig, destinationFile)
	code, out, err := testutils.RunOlake(ctx, t, th.TestConfig, args...)
	if err != nil || code != 0 {
		t.Fatal(testutils.RenderOlakeFailure(code, err, out))
	}
	t.Logf("clear-destination of %s succeeded on %s", clearedName, destinationType)

	// 2 and 3. the cleared table is gone from the destination
	contentsAfter := th.tableContents(ctx, t, destinationType, allNames)
	clearedContent, clearedLeft := contentsAfter[clearedName]
	require.Falsef(t, clearedLeft, "clear-destination left the cleared table %s in the %s destination: %s", clearedName, destinationType, clearedContent)

	// 4. the cleared table has no state left
	stateAfter := th.readStateFile(t)
	clearedNames := []string{clearedName}
	clearedWithStateAfter, err := th.streamsWithState(stateAfter, clearedNames)
	require.NoError(t, err)
	require.Empty(t, clearedWithStateAfter, "clear-destination left state for the cleared table %s", clearedName)

	// 5. every other table holds exactly what it held before
	for _, name := range keptNames {
		require.Equal(t, contentsBefore[name], contentsAfter[name], "clear-destination must not touch the table %s, which was not selected, in the %s destination", name, destinationType)
	}

	// 6. the state file is what it was, without the cleared table
	expectedState, err := canonicalState(stateBefore, clearedStreamID)
	require.NoError(t, err)
	actualState, err := canonicalState(stateAfter, "")
	require.NoError(t, err)
	require.Equal(t, expectedState, actualState, "after clear-destination the state file must be what it was without %s: the global position and the state of every other table must not change", clearedStreamID)

	if len(keptNames) == 0 {
		t.Logf("the suite has one table, so clear-destination was not checked against tables that were not selected")
	}
}
