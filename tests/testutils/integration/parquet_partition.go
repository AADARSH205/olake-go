package integration

import (
	"context"
	"path"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/datazip-inc/olake/tests/testutils"
	"github.com/datazip-inc/olake/tests/testutils/require"
)

// ParquetPartitionYear stands, in a ParquetPartitionCase folder, for the year a {now(),,YYYY} block
// writes: the sync's own clock, which a case cannot spell out.
const ParquetPartitionYear = "<YYYY>"

// ParquetPartitionCase is a driver's Parquet partition-path scenario: the partition regex its
// stream gets, and per sync the folders, relative to the table folder, that the sync must write
// its files to. A folder is the regex filled in with one row's values, so the folders pin down
// what the writer does with each kind of block.
type ParquetPartitionCase struct {
	Regex string
	// FullRefresh, Insert, Update and Delete are the folders of the files each sync adds; Update
	// follows evolve-schema, and an empty list means the sync adds no file.
	FullRefresh, Insert, Update, Delete []string
}

// TestParquetPartition syncs the handler's one table into a partitioned Parquet layout through a
// full refresh, a CDC insert, evolve-schema plus a CDC update, and a CDC delete. After each sync the
// files it added must sit in exactly the case's folders, and each folder must hold the sync's rows
// with the expected values and column types. The table's own filter and excluded columns stay on.
func (th *TestHandler) TestParquetPartition(t *testing.T, pc ParquetPartitionCase) {
	ctx := t.Context()
	specs := th.tables()
	require.Len(t, specs, 1, "the parquet partition suite drives one table")
	key := specs[0].Key
	th.Tables[key].PartitionRegex = pc.Regex // the handler owns its copy of the table
	spec := th.tables()[0]
	testTable := th.TableName(key)

	th.resetTable(ctx, t) // renders the catalog with the case's regex
	require.NoError(t, testutils.DeleteParquetTable(t, th.DestinationDB, testTable), "failed to reset the parquet table")

	steps := []struct {
		name       string
		operations []string
		useState   bool
		opSymbol   string
		expected   map[string]interface{}
		evolved    bool
		folders    []string
	}{
		{"Full-Refresh", nil, false, "r", spec.ExpectedData, false, pc.FullRefresh},
		{"CDC - insert", []string{"insert"}, true, "c", spec.ExpectedData, false, pc.Insert},
		{"CDC - update", []string{"evolve-schema", "update"}, true, "u",
			testutils.Ternary(spec.ExpectedCDCUpdatedData != nil, spec.ExpectedCDCUpdatedData, spec.ExpectedUpdatedData).(map[string]interface{}), true, pc.Update},
		{"CDC - delete", []string{"delete"}, true, "d", nil, true, pc.Delete},
	}
	// Each sync continues from the state the previous one wrote, so stop at the first failure.
	for _, step := range steps {
		if passed := t.Run(step.name, func(t *testing.T) {
			before := th.partitionedParquetFiles(ctx, t, testTable)
			for _, operation := range step.operations {
				th.ExecuteQuery(ctx, t, th.TestConfig, operation)
			}
			started := time.Now().UTC()
			require.NoError(t, testutils.RunSync(ctx, t, th.TestConfig, parquetS3DestinationFile, step.useState), "%s sync failed", step.name)
			if time.Now().UTC().Year() != started.Year() {
				t.Skipf("the %s sync ran across New Year, so the year its now() block wrote is ambiguous", step.name)
			}

			folders := []string{}
			for _, file := range th.partitionedParquetFiles(ctx, t, testTable) {
				if folder := path.Dir(file); !slices.Contains(before, file) && !slices.Contains(folders, folder) {
					folders = append(folders, folder)
				}
			}
			expected := make([]string, 0, len(step.folders))
			for _, folder := range step.folders {
				expected = append(expected, strings.ReplaceAll(folder, ParquetPartitionYear, strconv.Itoa(started.Year())))
			}
			slices.Sort(folders)
			slices.Sort(expected)
			require.Equal(t, expected, folders, "the %s sync wrote its files to other partition folders than %s names", step.name, pc.Regex)

			// A partition folder holds files like a table folder does, so each is verified as one.
			for _, folder := range folders {
				th.verifyParquet(t, spec, path.Join(testTable, folder), step.opSymbol, step.expected, step.evolved, step.name != "Full-Refresh")
			}
		}); !passed {
			t.Logf("stopping after %q failed; the remaining syncs depend on the state it did not write", step.name)
			break
		}
	}

	if testutils.KeepTestData() {
		t.Logf("keeping %s source data and parquet files as (%s) is set", th.Driver, testutils.KeepTestDataEnvVar)
		return
	}
	if err := testutils.DeleteParquetTable(t, th.DestinationDB, testTable); err != nil {
		t.Logf("cleanup: failed to delete the parquet table: %v", err)
	}
	th.ExecuteQuery(ctx, t, th.TestConfig, "drop")
}

// partitionedParquetFiles lists the table's committed parquet files, relative to its folder.
func (th *TestHandler) partitionedParquetFiles(ctx context.Context, t *testing.T, testTable string) []string {
	t.Helper()
	client, err := testutils.NewMinIOClient()
	require.NoError(t, err)
	files, err := testutils.ListPartitionedParquetFiles(ctx, client, th.DestinationDB, testTable)
	require.NoError(t, err, "failed to list the parquet files of %s/%s", th.DestinationDB, testTable)
	return files
}
