package integration

import (
	"testing"

	"github.com/datazip-inc/olake/tests/testutils"
	"github.com/datazip-inc/olake/tests/testutils/require"
)

// Test2PCIntegration runs the Two-Phase Commit (2PC) failure-recovery suite against the driver image: each of the
// driver's runs through TestCommonSync, on Iceberg only (a run must give no Parquet steps). Its incremental run sets
// KeepIcebergTables: the recovery steps read the rows and the olake_2pc table property the earlier steps wrote. It
// runs apart from the happy-path integration tests, so the two can be scheduled and reported separately.
func (th *TestHandler) Test2PCIntegration(t *testing.T, runs []SyncRun) {
	t.Run("Sync", func(t *testing.T) {
		for _, run := range runs {
			require.Empty(t, run.Parquet, "the 2PC suite runs on Iceberg only, but its %s run gives Parquet steps", run.Mode)
		}
		th.TestCommonSync(t, runs)

		if testutils.KeepTestData() {
			t.Logf("keeping %s 2PC sync test data (%s) is set", th.Driver, testutils.KeepTestDataEnvVar)
			return
		}
		th.ExecuteQuery(t.Context(), t, th.TestConfig, "drop")
		t.Logf("%s 2PC sync test cleanup", th.Driver)
	})
}

// TwoPCCDCSteps are the 2PC CDC steps of a database driver. They simulate a state-save failure mid-sync: save a
// checkpoint before the CDC insert, run it, then restore the checkpoint and insert a second row (insert_2pc), so
// the driver must recover without duplicating rows.
func (th *TestHandler) TwoPCCDCSteps() []SyncStep {
	return []SyncStep{
		{
			Name:               "Full-Refresh",
			Operation:          "",
			UseState:           false,
			OpSymbol:           "r",
			Expected:           th.ExpectedData(),
			VerifyNoDuplicates: true,
			ExpectedRowCount:   5,
		},
		{
			Name:             "CDC - insert",
			Operation:        "insert",
			UseState:         true,
			OpSymbol:         "c",
			Expected:         th.ExpectedData(),
			PreSetup:         []func(*testutils.TestConfig) error{testutils.SaveStateFile},
			ExpectedRowCount: 10,
		},
		{
			// Simulate 2PC failure: restore state to the pre-insert checkpoint, insert a second record, run sync.
			// The driver recovers: it advances state to the committed metadata LSN by making a bounded sync.
			// ExpectedRowCount=1 because no new data lands in Iceberg here, as it just recovers the sync from
			// state -> metadata LSN.
			Name:               "CDC - Recovery Sync",
			Operation:          "insert_2pc",
			UseState:           true,
			OpSymbol:           "c",
			Expected:           th.ExpectedData(),
			PreSetup:           []func(*testutils.TestConfig) error{testutils.RestoreStateFile},
			VerifyNoDuplicates: true,
			ExpectedRowCount:   1,
		},
		{
			// After the recovery sync advanced state to the committed metadata LSN, a normal sync should see both
			// the original insert and insert_2pc rows.
			Name:               "CDC - Post Recovery Sync",
			UseState:           true,
			OpSymbol:           "c",
			Expected:           th.ExpectedData(),
			VerifyNoDuplicates: true,
			ExpectedRowCount:   2,
		},
	}
}

// KafkaTwoPCSteps are Kafka's 2PC steps: the initial load, a second batch of messages, a recovery sync after
// insert_2pc, and a sync after the recovery. Kafka keeps no state checkpoint to restore, so each step checks the
// count of distinct rows the topic has reached.
func (th *TestHandler) KafkaTwoPCSteps() []SyncStep {
	return []SyncStep{
		{
			Name:               "CDC - initial load",
			Operation:          "",
			UseState:           false,
			OpSymbol:           "c",
			Expected:           th.ExpectedData(),
			VerifyNoDuplicates: true,
			ExpectedRowCount:   5,
		},
		{
			Name:               "CDC - insert",
			Operation:          "add",
			UseState:           true,
			OpSymbol:           "c",
			Expected:           th.ExpectedData(),
			VerifyNoDuplicates: true,
			ExpectedRowCount:   10,
		},
		{
			Name:               "CDC - Recovery Sync",
			Operation:          "insert_2pc",
			UseState:           true,
			OpSymbol:           "c",
			Expected:           th.ExpectedData(),
			VerifyNoDuplicates: true,
			ExpectedRowCount:   11,
		},
		{
			Name:               "CDC - Post Recovery Sync",
			UseState:           true,
			OpSymbol:           "c",
			Expected:           th.ExpectedData(),
			VerifyNoDuplicates: true,
			ExpectedRowCount:   12,
		},
	}
}

// TwoPCIncrementalSteps are the 2PC incremental steps. They simulate a state-save failure after the cursor
// advances: save a checkpoint before the incremental insert, run it, then restore the checkpoint and insert a
// second row (insert_2pc). The cursor must re-read the overlapping range, deduplicate the original insert via
// MERGE INTO, and surface only the net-new insert_2pc row.
func (th *TestHandler) TwoPCIncrementalSteps() []SyncStep {
	return []SyncStep{
		{
			Name:               "Full-Refresh",
			Operation:          "",
			UseState:           false,
			OpSymbol:           "r",
			Expected:           th.ExpectedData(),
			VerifyNoDuplicates: true,
			ExpectedRowCount:   5,
		},
		{
			Name:      "Incremental - insert",
			Operation: "insert",
			UseState:  true,
			OpSymbol:  "u",
			Expected:  th.ExpectedData(),
			PreSetup:  []func(*testutils.TestConfig) error{testutils.SaveStateFile},
		},
		{
			// Simulate 2PC failure: restore the cursor to the pre-insert checkpoint, insert a second record, run
			// sync. The cursor re-reads the range and deduplicates the original insert via MERGE INTO; insert_2pc
			// is net-new. ExpectedRowCount=1: only insert_2pc is visible (original deduplicated).
			Name:               "Incremental - State Save Failure Sync",
			Operation:          "insert_2pc",
			UseState:           true,
			OpSymbol:           "u",
			Expected:           th.ExpectedData(),
			PreSetup:           []func(*testutils.TestConfig) error{testutils.RestoreStateFile},
			VerifyNoDuplicates: true,
			ExpectedRowCount:   1,
		},
		{
			// After recovery, state is now consistent. A normal sync should see both the original insert row and
			// the insert_2pc row: 2 distinct records total.
			Name:               "Incremental - Post Recovery Sync",
			UseState:           true,
			OpSymbol:           "u",
			Expected:           th.ExpectedData(),
			VerifyNoDuplicates: true,
			ExpectedRowCount:   2, // insert row + insert_2pc row, both unique by _olake_id
		},
	}
}
