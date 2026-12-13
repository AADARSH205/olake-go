package integration

import (
	"context"
	"fmt"
	"slices"
	"testing"

	"github.com/datazip-inc/olake/tests/testutils"
	"github.com/datazip-inc/olake/tests/testutils/constants"
)

// TestSync runs the happy-path sync suite: full load, CDC and incremental, over both Iceberg writers
// and Parquet. It seeds its catalog from the committed catalog templates instead of discovering one, the way the
// 2PC and rebalance suites do -- TestDiscover already proves the two are identical.
func (th *TestHandler) TestSync(t *testing.T) {
	ctx := t.Context()

	th.TestCommonSync(t)

	// Iceberg row-index / delete-mode tests run on the base (legacy) writer config, the one
	// the java writer's table indexer serves; IcebergWriter pins it back after the arrow runs.
	if !slices.Contains(constants.SkipCDCDrivers, constants.DriverType(th.Driver)) && hasIcebergTableIndexTest(th.Driver) {
		t.Run("Iceberg Table Index Eq to Pos Conversion", func(t *testing.T) {
			if err := th.IcebergWriter(ctx, t, false, th.testIcebergEqToPosConversion); err != nil {
				t.Fatalf("Iceberg Table Index Eq to Pos Conversion test failed: %v", err)
			}
		})
		t.Run("Iceberg Table Index Clean Table Positional", func(t *testing.T) {
			if err := th.IcebergWriter(ctx, t, false, th.testIcebergCleanTablePositionalWithPebbleIndex); err != nil {
				t.Fatalf("Iceberg Table Index Clean Table Positional test failed: %v", err)
			}
		})
		t.Run("Iceberg Table Index Rebuild Index From Scratch", func(t *testing.T) {
			if err := th.IcebergWriter(ctx, t, false, th.testIcebergRebuildIndexFromScratch); err != nil {
				t.Fatalf("Iceberg Table Index Rebuild Index From Scratch test failed: %v", err)
			}
		})
	}

	t.Run("Azurite", func(t *testing.T) {
		if err := th.testAzureBlob(ctx, t); err != nil {
			t.Fatalf("Parquet Azurite test failed: %v", err)
		}
	})

	// Asserts the writer splits bulk output into size-bounded files without losing rows. Runs
	// last: it replaces the table contents and clears the catalog's regex/filter config.
	if hasParquetRollingTest(th.Driver) {
		t.Run("Parquet Rolling", func(t *testing.T) {
			if err := th.testParquetRolling(ctx, t); err != nil {
				t.Fatalf("Parquet Rolling test failed: %v", err)
			}
		})
	}

	// 3. Clean up
	if testutils.KeepTestData() {
		t.Logf("keeping %s source data for Sync as (%s) is set", th.Driver, testutils.KeepTestDataEnvVar)
		return
	}
	th.ExecuteQuery(ctx, t, th.TestConfig, "drop")
	t.Logf("%s sync test cleanup", th.Driver)
}

// TestCommonSync is the boilerplate every sync suite runs: seed the source, then full load, CDC and incremental
// over both Iceberg writers and Parquet. Each of those scenarios renders the catalog for its own destination (see
// resetTable), because the two destinations read the partition regex in different formats.
// It leaves the source table in place: dropping it afterwards is the caller's job, as TestSync does.
func (th *TestHandler) TestCommonSync(t *testing.T) {
	ctx := t.Context()

	// 1. Query on test table; drop first so an aborted run's leftovers cannot survive
	// the CREATE IF NOT EXISTS
	th.ExecuteQuery(ctx, t, th.TestConfig, "drop")
	th.ExecuteQuery(ctx, t, th.TestConfig, "create")
	th.ExecuteQuery(ctx, t, th.TestConfig, "clean")
	th.ExecuteQuery(ctx, t, th.TestConfig, th.seedOp())

	writerTypes := []struct {
		name     string
		useArrow bool
	}{
		{"Legacy", false},
		{"Arrow", true},
	}

	// Skip cdc tests for drivers not supporting cdc mode
	if !slices.Contains(constants.SkipCDCDrivers, constants.DriverType(th.Driver)) {
		for _, wt := range writerTypes {
			t.Run(fmt.Sprintf("Iceberg (%s) Full load + CDC tests", wt.name), func(t *testing.T) {
				if err := th.IcebergWriter(ctx, t, wt.useArrow, th.IcebergFullLoadAndCDC); err != nil {
					t.Fatalf("Iceberg (%s) Full load + CDC tests failed: %v", wt.name, err)
				}
			})
		}

		t.Run("Parquet Full load + CDC tests", func(t *testing.T) {
			if err := th.ParquetFullLoadAndCDC(ctx, t); err != nil {
				t.Fatalf("Parquet Full load + CDC tests failed: %v", err)
			}
		})
	}

	// Skip incremental tests for drivers not supporting incremental mode
	if th.Driver != string(constants.Kafka) {
		for _, wt := range writerTypes {
			t.Run(fmt.Sprintf("Iceberg (%s) Full load + Incremental tests", wt.name), func(t *testing.T) {
				if err := th.IcebergWriter(ctx, t, wt.useArrow, th.IcebergFullLoadAndIncremental); err != nil {
					t.Fatalf("Iceberg (%s) Full load + Incremental tests failed: %v", wt.name, err)
				}
			})
		}

		t.Run("Parquet Full load + Incremental tests", func(t *testing.T) {
			if err := th.ParquetFullLoadAndIncremental(ctx, t); err != nil {
				t.Fatalf("Parquet Full load + Incremental tests failed: %v", err)
			}
		})
	}
}

// IcebergFullLoadAndCDC tests Full load and CDC operations
func (th *TestHandler) IcebergFullLoadAndCDC(
	ctx context.Context,
	t *testing.T,
) error {
	t.Log("Starting Iceberg Full load + CDC tests")

	th.resetTable(ctx, t, "iceberg")

	dbTestCases := []syncTestCase{
		{
			name:      "Full-Refresh",
			operation: "",
			useState:  false,
			opSymbol:  "r",
			expected:  th.expectedRowsForOperation(th.seedOp()),
		},
		{
			name:      "CDC - insert",
			operation: "insert",
			useState:  true,
			opSymbol:  "c",
			expected:  th.expectedRowsForOperation("insert"),
		},
		{
			name:      "CDC - update",
			operation: "cdc_update",
			useState:  true,
			opSymbol:  "u",
			expected:  th.expectedRowsForOperation("cdc_update"),
		},
		{
			name:      "CDC - delete",
			operation: "delete",
			useState:  true,
			opSymbol:  "d",
			expected:  nil,
		},
	}

	kafkaTestCases := []syncTestCase{
		{
			name:      "CDC - strict - insert",
			operation: "",
			useState:  false,
			opSymbol:  "c",
			expected:  th.expectedRowsForOperation(th.seedOp()),
		},
		{
			name:      "CDC - strict - update",
			operation: "update",
			useState:  true,
			opSymbol:  "c",
			expected:  th.expectedRowsForOperation("update"),
		},
	}

	testCases := testutils.Ternary(th.Driver == string(constants.Kafka), kafkaTestCases, dbTestCases).([]syncTestCase)
	if len(th.DedupKeys) > 0 {
		updateOp := "upsert_update"
		if th.UpsertUpdateOp != "" {
			updateOp = th.UpsertUpdateOp
		}
		testCases = []syncTestCase{
			{
				name:      "CDC - strict - insert",
				operation: "",
				useState:  false,
				opSymbol:  "c",
				expected:  th.expectedRowsForOperation(th.seedOp()),
			},
			{
				name:      "CDC - strict - update",
				operation: updateOp,
				useState:  true,
				opSymbol:  "u",
				expected:  th.expectedRowsForOperation(updateOp),
			},
		}
		if !th.SkipTombstone {
			testCases = append(testCases, syncTestCase{
				name:      "CDC - strict - delete",
				operation: "upsert_tombstone",
				useState:  true,
				opSymbol:  "d",
				expected:  nil,
			})
		}
	}

	// Run each test case. t.Fatalf below ends only its own subtest, so stop the loop explicitly:
	// every case after the first failure is a stateful sync built on state the failed one never
	// wrote, and it costs a full sync each to learn nothing.
	scenario := th.newScenario()
	for _, tc := range testCases {
		if scenario.runCase(t, tc.name, func(t *testing.T) {
			// schema evolution
			if tc.operation == "update" || tc.operation == "cdc_update" {
				if !th.SkipSchemaEvolution {
					th.ExecuteQuery(ctx, t, th.TestConfig, "evolve-schema")
				}
			}

			if err := th.runSyncAndVerify(
				ctx,
				t,
				scenario,
				tc.useState,
				"iceberg",
				tc.operation,
				tc.opSymbol,
				tc.expected,
				tc.name != "Full-Refresh",
			); err != nil {
				t.Fatalf("%s test failed: %v", tc.name, err)
			}
		}) {
			break
		}
	}

	t.Log("Iceberg Full load + CDC tests completed successfully")

	if testutils.KeepTestData() {
		t.Logf("keeping %s source data (%s) is set", th.Driver, testutils.KeepTestDataEnvVar)
		return nil
	}
	// Drop the Iceberg table after all tests are finished
	testutils.DropIcebergTables(t, th.TableNames(), th.DestinationDB)

	return nil
}

// IcebergFullLoadAndCDC tests Full load and CDC operations
func (th *TestHandler) ParquetFullLoadAndCDC(
	ctx context.Context,
	t *testing.T,
) error {
	t.Log("Starting Parquet Full load + CDC tests")

	th.resetTable(ctx, t, "parquet")
	if err := testutils.DeleteParquetTables(t, th.DestinationDB, th.TableNames()); err != nil {
		return err
	}

	dbTestCases := []syncTestCase{
		{
			name:      "Full-Refresh",
			operation: "",
			useState:  false,
			opSymbol:  "r",
			expected:  th.expectedRowsForOperation(th.seedOp()),
		},
		{
			name:      "CDC - insert",
			operation: "insert",
			useState:  true,
			opSymbol:  "c",
			expected:  th.expectedRowsForOperation("insert"),
		},
		{
			name:      "CDC - update",
			operation: "cdc_update",
			useState:  true,
			opSymbol:  "u",
			expected:  th.expectedRowsForOperation("cdc_update"),
		},
		{
			name:      "CDC - delete",
			operation: "delete",
			useState:  true,
			opSymbol:  "d",
			expected:  nil,
		},
	}

	kafkaTestCases := []syncTestCase{
		{
			name:      "CDC - strict - insert",
			operation: "",
			useState:  false,
			opSymbol:  "c",
			expected:  th.expectedRowsForOperation(th.seedOp()),
		},
		{
			name:      "CDC - strict - update",
			operation: "update",
			useState:  true,
			opSymbol:  "c",
			expected:  th.expectedRowsForOperation("update"),
		},
	}

	testCases := testutils.Ternary(th.Driver == string(constants.Kafka), kafkaTestCases, dbTestCases).([]syncTestCase)
	if len(th.DedupKeys) > 0 {
		updateOp := "upsert_update"
		if th.UpsertUpdateOp != "" {
			updateOp = th.UpsertUpdateOp
		}
		testCases = []syncTestCase{
			{
				name:      "CDC - strict - insert",
				operation: "",
				useState:  false,
				opSymbol:  "u",
				expected:  th.expectedRowsForOperation(th.seedOp()),
			},
			{
				name:      "CDC - strict - update",
				operation: updateOp,
				useState:  true,
				opSymbol:  "u",
				expected:  th.expectedRowsForOperation(updateOp),
			},
		}
		if !th.SkipTombstone {
			testCases = append(testCases, syncTestCase{
				name:      "CDC - strict - delete",
				operation: "upsert_tombstone",
				useState:  true,
				opSymbol:  "d",
				expected:  nil,
			})
		}
	}

	// Run each test case, stopping at the first failure -- see the same loop in
	// IcebergFullLoadAndCDC for why continuing only burns syncs.
	scenario := th.newScenario()
	for _, tc := range testCases {
		if scenario.runCase(t, tc.name, func(t *testing.T) {
			// schema evolution
			if tc.operation == "update" || tc.operation == "cdc_update" {
				if !th.SkipSchemaEvolution {
					th.ExecuteQuery(ctx, t, th.TestConfig, "evolve-schema")
				}
			}

			if err := th.deleteParquetFiles(t, scenario.active()); err != nil {
				t.Fatalf("Failed to delete parquet files before %s: %v", tc.name, err)
			}

			if err := th.runSyncAndVerify(
				ctx,
				t,
				scenario,
				tc.useState,
				"parquet",
				tc.operation,
				tc.opSymbol,
				tc.expected,
				tc.name != "Full-Refresh",
			); err != nil {
				t.Fatalf("%s test failed: %v", tc.name, err)
			}
		}) {
			break
		}
	}

	t.Log("Parquet Full load + CDC tests completed successfully")
	return nil
}

// TODO: add incremntal test for string time, timestamp with timezone, datetime, float, int as cursor field
// IcebergFullLoadAndIncremental tests Full load and Incremental operations
func (th *TestHandler) IcebergFullLoadAndIncremental(
	ctx context.Context,
	t *testing.T,
) error {
	t.Log("Starting Iceberg Full load + Incremental tests")

	th.resetTable(ctx, t, "iceberg")

	// Patch the catalog: set sync_mode = incremental, cursor_field = "id"
	if err := th.updateStreamsConfig("incremental"); err != nil {
		return fmt.Errorf("failed to patch the catalog for incremental: %s", err)
	}

	// Test cases for incremental sync
	incrementalTestCases := []syncTestCase{
		{
			name:      "Full-Refresh",
			operation: "",
			useState:  false,
			opSymbol:  "r",
			expected:  th.expectedRowsForOperation(th.seedOp()),
		},
		{
			name:      "Incremental - insert",
			operation: "insert",
			useState:  true,
			opSymbol:  "u",
			expected:  th.expectedRowsForOperation("insert"),
		},
		{
			name:      "Incremental - update",
			operation: "update",
			useState:  true,
			opSymbol:  "u",
			expected:  th.expectedRowsForOperation("update"),
		},
	}

	// Run each incremental test case, stopping at the first failure -- see the same loop in
	// IcebergFullLoadAndCDC for why continuing only burns syncs.
	scenario := th.newScenario()
	for _, tc := range incrementalTestCases {
		if scenario.runCase(t, tc.name, func(t *testing.T) {
			// schema evolution
			if tc.operation == "update" || tc.operation == "cdc_update" {
				if !th.SkipSchemaEvolution {
					th.ExecuteQuery(ctx, t, th.TestConfig, "evolve-schema")
				}
			}

			// drop iceberg table before sync
			testutils.DropIcebergTables(t, th.TableNames(), th.DestinationDB)

			if err := th.runSyncAndVerify(
				ctx,
				t,
				scenario,
				tc.useState,
				"iceberg",
				tc.operation,
				tc.opSymbol,
				tc.expected,
				false,
			); err != nil {
				t.Fatalf("Incremental test %s failed: %v", tc.name, err)
			}
		}) {
			break
		}
	}

	t.Log("Iceberg Full load + Incremental tests completed successfully")

	if testutils.KeepTestData() {
		t.Logf("keeping %s source data (%s) is set", th.Driver, testutils.KeepTestDataEnvVar)
		return nil
	}
	testutils.DropIcebergTables(t, th.TableNames(), th.DestinationDB)

	return nil
}

// ParquetFullLoadAndIncremental tests Full load and Incremental operations for Parquet
func (th *TestHandler) ParquetFullLoadAndIncremental(
	ctx context.Context,
	t *testing.T,
) error {
	t.Log("Starting Parquet Full load + Incremental tests")

	th.resetTable(ctx, t, "parquet")
	if err := testutils.DeleteParquetTables(t, th.DestinationDB, th.TableNames()); err != nil {
		return err
	}

	// Patch the catalog: set sync_mode = incremental, cursor_field = "id"
	if err := th.updateStreamsConfig("incremental"); err != nil {
		return fmt.Errorf("failed to patch the catalog for incremental: %s", err)
	}

	// Test cases for incremental sync
	incrementalTestCases := []syncTestCase{
		{
			name:      "Full-Refresh",
			operation: "",
			useState:  false,
			opSymbol:  "r",
			expected:  th.expectedRowsForOperation(th.seedOp()),
		},
		{
			name:      "Incremental - insert",
			operation: "insert",
			useState:  true,
			opSymbol:  "u",
			expected:  th.expectedRowsForOperation("insert"),
		},
		{
			name:      "Incremental - update",
			operation: "update",
			useState:  true,
			opSymbol:  "u",
			expected:  th.expectedRowsForOperation("update"),
		},
	}

	// Run each incremental test case, stopping at the first failure -- see the same loop in
	// IcebergFullLoadAndCDC for why continuing only burns syncs.
	scenario := th.newScenario()
	for _, tc := range incrementalTestCases {
		if scenario.runCase(t, tc.name, func(t *testing.T) {
			// schema evolution
			if tc.operation == "update" || tc.operation == "cdc_update" {
				if !th.SkipSchemaEvolution {
					th.ExecuteQuery(ctx, t, th.TestConfig, "evolve-schema")
				}
			}

			if err := th.deleteParquetFiles(t, scenario.active()); err != nil {
				t.Fatalf("Failed to delete parquet files before %s: %v", tc.name, err)
			}

			if err := th.runSyncAndVerify(
				ctx,
				t,
				scenario,
				tc.useState,
				"parquet",
				tc.operation,
				tc.opSymbol,
				tc.expected,
				false,
			); err != nil {
				t.Fatalf("Incremental test %s failed: %v", tc.name, err)
			}
		}) {
			break
		}
	}

	t.Log("Parquet Full load + Incremental tests completed successfully")
	return nil
}
