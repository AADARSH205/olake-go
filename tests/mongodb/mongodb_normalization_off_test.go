package mongodb

import (
	"testing"

	"github.com/datazip-inc/olake/tests/testutils"
	"github.com/datazip-inc/olake/tests/testutils/integration"
)

// The MongoDB normalization off suite syncs the default collection with normalization off through the common sync
// (TestCommonSync: full load, CDC and incremental, on both Iceberg writers and on Parquet). Off is what a MongoDB
// stream gets when its catalog sets nothing (drivers/abstract/abstract.go: on for the relational drivers only), and
// every other suite turns it on. Off, the writer keeps each document as JSON in one "data" column beside the olake
// columns, and Iceberg keeps the partition columns as columns too. Verify matches the rows by the id read from that
// JSON, requires that no other source field is a column, and checks the partitions as it does for any table.
//
// The suite has no filter, and with normalization off a filter_config is not applied anyway
// (types.ConfiguredStream.GetFilter). So it seeds with "add_unfiltered" and inserts with "insert_unfiltered": the
// standard documents without the one the other suites' filter drops, so the steps expect the standard rows.

// TestMongodbNormalizationOffSync runs the suite once with a partition regex and once without.
func TestMongodbNormalizationOffSync(t *testing.T) {
	t.Parallel()
	testCases := []struct {
		name                  string
		icebergPartitionRegex string
		parquetPartitionRegex string
	}{
		{
			// Iceberg keeps _id as a column beside "data", because the partition spec names a column
			// (destination/iceberg/iceberg.go, Setup and FlattenAndCleanData). Parquet names the folder from the
			// document itself (destination/parquet/parquet.go, getPartitionedFilePath).
			name:                  "partitioned",
			icebergPartitionRegex: "/{_id,identity}",
			parquetPartitionRegex: "/{_id,null__id,}",
		},
		{
			// no partition column: the table holds the olake columns and "data" alone
			name: "unpartitioned",
		},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			// the standard sync config, with normalization off, no filter and the case's regexes
			cfg := mongodbSyncConfig(t)
			off := false
			spec := cfg.Tables[mongodbDefaultTableKey]
			spec.Normalization = &off
			spec.FilterConfig = ""
			spec.IcebergPartitionRegex = tc.icebergPartitionRegex
			spec.ParquetPartitionRegex = tc.parquetPartitionRegex
			cfg.TestCommonSync(t, []integration.SyncRun{
				{Mode: "cdc", SeedOp: "add_unfiltered", Iceberg: mongodbNormalizationOffCDCSteps(cfg), Parquet: mongodbNormalizationOffCDCSteps(cfg)},
				{Mode: "incremental", SeedOp: "add_unfiltered", Iceberg: mongodbNormalizationOffIncrementalSteps(cfg), Parquet: mongodbNormalizationOffIncrementalSteps(cfg)},
			})
			if !testutils.KeepTestData() {
				cfg.ExecuteQuery(t.Context(), t, cfg.TestConfig, "drop")
			}
		})
	}
}

// mongodbNormalizationOffCDCSteps are the standard full load and CDC steps, with the source written by the
// unfiltered operations; they expect the standard rows.
func mongodbNormalizationOffCDCSteps(cfg *integration.TestHandler) []integration.SyncStep {
	return []integration.SyncStep{
		{
			Name:      "Full-Refresh",
			Operation: "",
			UseState:  false,
			OpSymbol:  "r",
			Expected:  cfg.ExpectedRowsForOperation("add"),
		},
		{
			Name:      "CDC - insert",
			Operation: "insert_unfiltered",
			UseState:  true,
			OpSymbol:  "c",
			Expected:  cfg.ExpectedRowsForOperation("insert"),
		},
		{
			Name:      "CDC - update",
			Operation: "cdc_update",
			UseState:  true,
			OpSymbol:  "u",
			Expected:  cfg.ExpectedRowsForOperation("cdc_update"),
		},
		{
			Name:      "CDC - delete",
			Operation: "delete",
			UseState:  true,
			OpSymbol:  "d",
			Expected:  nil,
		},
	}
}

// mongodbNormalizationOffIncrementalSteps are the standard full load and incremental steps, with the source written
// by the unfiltered operations; they expect the standard rows.
func mongodbNormalizationOffIncrementalSteps(cfg *integration.TestHandler) []integration.SyncStep {
	return []integration.SyncStep{
		{
			Name:      "Full-Refresh",
			Operation: "",
			UseState:  false,
			OpSymbol:  "r",
			Expected:  cfg.ExpectedRowsForOperation("add"),
		},
		{
			Name:      "Incremental - insert",
			Operation: "insert_unfiltered",
			UseState:  true,
			OpSymbol:  "u",
			Expected:  cfg.ExpectedRowsForOperation("insert"),
		},
		{
			Name:      "Incremental - update",
			Operation: "update",
			UseState:  true,
			OpSymbol:  "u",
			Expected:  cfg.ExpectedRowsForOperation("update"),
		},
	}
}
