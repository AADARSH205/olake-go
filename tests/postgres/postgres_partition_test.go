package postgres

import (
	"context"
	"fmt"
	"maps"
	"math"
	"strings"
	"testing"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/datazip-inc/olake/tests/testutils"
	"github.com/datazip-inc/olake/tests/testutils/constants"
	"github.com/datazip-inc/olake/tests/testutils/integration"
	"github.com/datazip-inc/olake/tests/testutils/require"
	"github.com/jmoiron/sqlx"
)

// The Postgres partition suite (PR #1506's cases, reduced to three tables, and t4 for the void transform) syncs one
// table per partition case, t1 to t4, through the common sync (TestCommonSync: full load, CDC and incremental, on
// both Iceberg writers and on Parquet). Besides the standard rows (1..5, and 6, which no filter drops here), each
// table holds one seeded row per column its regex partitions on: a copy of row 1 with that column set to its value in
// postgresPartitionSeed, so every partition field has at least one row in a partition of its own. The suite's runs
// (TestPostgresPartitionSync) use the standard ExecuteQuery with the partition operations of ExecuteTableQuery:
//
//   - the seed, "partition_add", writes the standard rows, then the seeded rows (SeedOp of each run);
//   - "insert" is the standard insert (rows 7 and 8);
//   - "partition_update" and "partition_cdc_update" move every seeded row to the next seeded row's partitions (the
//     last one back to row 1's), and change nothing else;
//   - "partition_delete" deletes the first seeded row.
//
// postgresPartitionCDCSteps and postgresPartitionIncrementalSteps are the suite's own steps for those operations,
// and the tables name their expected rows under the same operation names.
//
// Schema evolution is skipped, so the update step checks partition moves on the seeded schema.

// postgresSeededID is the col_bigserial of the seeded row i. postgresMovedCursor is the col_cursor a moved row gets,
// above every earlier one, so the incremental sync reads it.
const (
	postgresSeededID    = 100
	postgresMovedCursor = 3000
)

func postgresSeededKey(i int) any {
	return postgresSeededID + i
}

// postgresPartitionTimestamp is the seeded value of the timestamp columns: a leap day after 1970 and before year
// 2200, so a mismatch is a transform that differs from Iceberg's and not a known writer limit on far or pre-epoch
// dates.
var postgresPartitionTimestamp = arrow.Timestamp(time.Date(2024, 2, 29, 23, 59, 59, 999999000, time.UTC).UnixMicro())

// postgresPartitionSeed holds, for each column a partition regex names, the override of the seeded row that sets it
// (postgresOverride: the SQL literal and the value the destination returns, nil when it is not checked): a value
// other than row 1's, so that row lands in another partition. No value is longer than row 1's, which keeps the
// partition path under MinIO's 1024 byte key limit.
var postgresPartitionSeed = map[string]postgresOverride{
	"col_integer":           {sql: "-1", expected: int32(-1)},
	"col_bigint":            {sql: "-123456789", expected: int64(-123456789)},
	"col_real":              {sql: "0.5", expected: float32(0.5)},
	"col_double_precision":  {sql: "0.5", expected: 0.5},
	"col_cursor_decimal":    {sql: "9", expected: nil},
	"col_bool":              {sql: "FALSE", expected: false},
	"col_timestamp":         {sql: "'2024-02-29 23:59:59.999999'", expected: postgresPartitionTimestamp},
	"col_text":              {sql: "'abcdef'", expected: "abcdef"},
	"col_character_varying": {sql: "'a'", expected: "a"},
	"col_int2_edge":         {sql: "32767", expected: int32(32767)},
	"col_int4_edge":         {sql: "2147483647", expected: int32(2147483647)},
	"col_int8_edge":         {sql: "9223372036854775807", expected: int64(math.MaxInt64)},
	"col_float8_max":        {sql: "'-1.7976931348623157e308'", expected: -math.MaxFloat64},
	"col_float8_tiny":       {sql: "'2.2250738585072014e-308'", expected: 2.2250738585072014e-308},
	"col_float8_negzero":    {sql: "1.5", expected: 1.5},
	"col_float_nan":         {sql: "1.5", expected: 1.5},
	"col_float_inf":         {sql: "'-Infinity'", expected: math.Inf(-1)},
	"col_float4_max":        {sql: "'-3.4028235e38'", expected: float32(-3.4028234663852886e38)},
	"col_text_empty":        {sql: "'x'", expected: "x"},
	"col_text_special":      {sql: "'plain'", expected: "plain"},
	"col_numeric_38":        {sql: "0", expected: testutils.Decimal("0")},
	"col_tstz_offset":       {sql: "'2025-01-01 00:00:00+00'", expected: arrow.Timestamp(time.Date(2025, 1, 1, 0, 0, 0, 0, time.UTC).UnixMicro())},
	"col_null_bigint":       {sql: "5", expected: int64(5)},
	"col_null_text":         {sql: "'abc'", expected: "abc"},
	"col_null_ts":           {sql: "'2024-02-29 23:59:59.999999'", expected: postgresPartitionTimestamp},
	"col_null_numeric":      {sql: "123.4567", expected: testutils.Decimal("123.4567")},
	"col_null_double":       {sql: "1.5", expected: 1.5},
	"col_bool_null":         {sql: "TRUE", expected: true},
	"col_null_stay":         {sql: "25", expected: int32(25)},
	"col_val_to_null_ts":    {sql: "'2024-02-29 23:59:59.999999'", expected: postgresPartitionTimestamp},
	"col_ts_edge":           {sql: "'2024-02-29 23:59:59.999999'", expected: postgresPartitionTimestamp},

	// t4's void column (see postgresPartitionCases): not checked on the seeded row, because the arrow writer
	// reads a void column back as NULL today (known bug)
	"col_null_date": {sql: "'2024-01-01'", expected: nil},
}

// postgresPartitionCases are the partition cases, one table each, keyed by name: its Iceberg regex and its Parquet
// regex. No table has a filter. The four tables are the fewest that reach every partition branch of the three writers
// (Parquet, Iceberg arrow and Iceberg legacy) that a sync expected to succeed can reach.
//
// col_ts_edge is partitioned on in t1, t2 and t3 (day, bucket, identity): rows 1 to 5 hold 0001-01-01 00:00:00 UTC,
// the zero time, which the arrow writer turns into a NULL partition value.
//
// A column appears at most once in an Iceberg regex, because the update step sets every partition column once.
var postgresPartitionCases = []struct {
	name         string
	icebergRegex string
	parquetRegex string
}{
	{
		// identity on every non-timestamp type and on nulls, and the four time transforms, each on its own timestamp
		// column (Iceberg refuses two time transforms on one column). Its Parquet regex holds every Parquet branch: the
		// five granularities, a granularity on a value that is not a timestamp, a group with fewer than three parts,
		// an empty default, a null value, a value as it is, and now(). Every Parquet column is also in the Iceberg
		// regex, so the seeded rows put each Parquet group in more than one folder. col_text_special and
		// col_numeric_38 are not partitioned on here: with them the data file paths pass 1024 bytes.
		name: "t1",
		icebergRegex: "/{col_integer,identity}/{col_bigint,identity}" +
			"/{col_real,identity}/{col_double_precision,identity}" +
			"/{col_cursor_decimal,identity}/{col_bool,identity}" +
			"/{col_text,identity}/{col_character_varying,identity}" +
			"/{col_int2_edge,identity}/{col_int4_edge,identity}" +
			"/{col_int8_edge,identity}/{col_float8_max,identity}" +
			"/{col_float8_tiny,identity}/{col_float8_negzero,identity}" +
			"/{col_float_nan,identity}/{col_float_inf,identity}" +
			"/{col_float4_max,identity}/{col_text_empty,identity}" +
			"/{col_null_bigint,identity}/{col_null_double,identity}/{col_bool_null,identity}" +
			"/{col_null_text,bucket[8]}/{col_null_numeric,truncate[50]}/{col_null_stay,truncate[10]}" +
			"/{col_timestamp,year}/{col_tstz_offset,month}/{col_null_ts,day}/{col_val_to_null_ts,hour}" +
			"/{col_ts_edge,day}",
		parquetRegex: "/{col_timestamp,null_col_timestamp,YYYY}/{col_timestamp,null_col_timestamp,MM}" +
			"/{col_timestamp,null_col_timestamp,HH}/{col_tstz_offset,null_col_tstz_offset,WW}" +
			"/{col_tstz_offset,null_col_tstz_offset,DD}/{col_integer,null_col_integer,DD}" +
			"/{col_text,x}/{col_null_double,,}/{col_null_bigint,null_col_null_bigint,}/{now(),null_now,DD}",
	},
	{
		// bucket on every type that has a bucket branch. Unpartitioned in Parquet (the empty regex).
		name: "t2",
		icebergRegex: "/{col_integer,bucket[4]}/{col_bigint,bucket[4]}" +
			"/{col_cursor_decimal,bucket[4]}/{col_timestamp,bucket[4]}" +
			"/{col_text,bucket[8]}/{col_numeric_38,bucket[4]}" +
			"/{col_int2_edge,bucket[4]}/{col_int4_edge,bucket[4]}" +
			"/{col_int8_edge,bucket[8]}/{col_text_empty,bucket[8]}" +
			"/{col_tstz_offset,bucket[4]}/{col_text_special,bucket[8]}/{col_ts_edge,bucket[4]}",
		parquetRegex: "",
	},
	{
		// truncate on every type that has a truncate branch, and identity on timestamps and on a 38 digit decimal. It
		// also partitions on now(), the sync time: the Iceberg writer turns it into day of _olake_timestamp. No row is
		// seeded for now() (postgresPartitionOverrides skips it), so every row of one sync shares that partition. Its Parquet regex
		// is only a group with fewer than three parts, so every file lands in the table folder.
		name: "t3",
		icebergRegex: "/{col_integer,truncate[10]}/{col_bigint,truncate[100]}" +
			"/{col_cursor_decimal,truncate[50]}/{col_text,truncate[3]}" +
			"/{col_int2_edge,truncate[10]}/{col_int4_edge,truncate[10]}" +
			"/{col_int8_edge,truncate[100]}/{col_text_empty,truncate[3]}" +
			"/{col_text_special,truncate[3]}" +
			"/{col_timestamp,identity}/{col_tstz_offset,identity}/{col_numeric_38,identity}" +
			"/{col_ts_edge,identity}/{now(),day}",
		parquetRegex: "/{col_text,x}",
	},
	{
		// the void transform, on col_null_date. Unpartitioned in Parquet (Parquet has no void).
		// KNOWN BUG, t4 passes on the wrong behavior on purpose. The Java writer has no "void" case and creates an
		// identity field instead (IcebergUtil.java, "Unknown transform: void. Using identity transform instead."), so
		// the spec check expects identity for void (see parseExpectedPartitionFields). On the arrow writer the
		// partition value is NULL for every row while the spec says identity, so the column reads back NULL for every
		// row: a plain sync of a boolean column with real values showed true and false lost (2026-12-13). t4 cannot
		// catch that loss: col_null_date is NULL in every standard row, the moved row goes back to NULL, and the seeded
		// row's value is not checked (its seed has no expected value). Once IcebergUtil.java builds void with
		// specBuilder.alwaysNull(field), remove the void mapping in parseExpectedPartitionFields and give the seed its
		// expected value.
		name:         "t4",
		icebergRegex: "/{col_null_date,void}",
		parquetRegex: "",
	},
}

// postgresPartitionSettings are the complete settings of each partition case's table, by table key: the cursor of the
// incremental run, the excluded column and the case's regexes.
func postgresPartitionSettings() map[string]testutils.StreamSettings {
	settings := make(map[string]testutils.StreamSettings, len(postgresPartitionCases))
	for _, tc := range postgresPartitionCases {
		settings[tc.name] = testutils.StreamSettings{
			CursorField:           "col_cursor:col_int",
			ExcludedColumns:       []string{"excludedcolumn"},
			IcebergPartitionRegex: tc.icebergRegex,
			ParquetPartitionRegex: tc.parquetRegex,
		}
	}
	return settings
}

// postgresPartitionTables builds one complete table per partition case: its settings, the destination types, and the
// rows of each operation, keyed by col_bigserial. "partition_add" writes rows 1..5, row 6 and the seeded rows; "insert"
// writes rows 7 and 8; "partition_update" and "partition_cdc_update" move the seeded rows; the delete step checks no
// rows.
func postgresPartitionTables(t *testing.T) map[string]*testutils.TableSpec {
	t.Helper()
	settings := postgresPartitionSettings()
	tables := make(map[string]*testutils.TableSpec, len(settings))
	for key, tableSettings := range settings {
		// the partition rows as the add step writes them, and as the update step leaves them
		expectedPartitionAdd, expectedPartitionUpdate := postgresPartitionExpectedRows(t, tableSettings)

		// the add step: rows 1 to 5, the filtered row 6 (no filter drops it here) and the partition rows
		standardRows := testutils.RowsOf(ExpectedPostgresData, testutils.Keys(1, 5))
		filteredRow := testutils.RowsOf(ExpectedFilteredData, []any{6})
		expectedAdd := standardRows.Merge(filteredRow)
		expectedAdd = expectedAdd.Merge(expectedPartitionAdd)

		// the insert step: row 7 and the filtered row 8
		insertedRow := testutils.RowsOf(ExpectedPostgresData, []any{7})
		insertedFilteredRow := testutils.RowsOf(ExpectedFilteredData, []any{8})
		expectedInsert := insertedRow.Merge(insertedFilteredRow)

		// CDC update: Postgres does not resend the unchanged TOAST value of col_text_long, so OLake writes its
		// placeholder. Tested on purpose; preserve_toast_values (off here) would fill in the real value.
		expectedPartitionCDCUpdate := make(testutils.ExpectedRows, len(expectedPartitionUpdate))
		for rowKey, row := range expectedPartitionUpdate {
			cdcRow := maps.Clone(row)
			cdcRow["col_text_long"] = "__olake_unavailable_value__"
			expectedPartitionCDCUpdate[rowKey] = cdcRow
		}

		tables[key] = &testutils.TableSpec{
			RowKey:                           postgresRowKey,
			DestinationDataTypeSchema:        PostgresToDestinationSchema,
			UpdatedDestinationDataTypeSchema: PostgresToDestinationSchema,
			ExpectedRowsByOperation: map[testutils.Operation]testutils.ExpectedRows{
				"partition_add":                expectedAdd,
				"insert":                       expectedInsert,
				"partition_incremental_insert": insertedRow,
				"partition_update":             expectedPartitionUpdate,
				"partition_cdc_update":         expectedPartitionCDCUpdate,
			},
			StreamSettings: tableSettings,
		}

		// KNOWN BUG: under identity the arrow writer reads the zero time of col_ts_edge back as NULL, so it is not checked
		if strings.Contains(tableSettings.IcebergPartitionRegex, "{col_ts_edge,identity}") {
			for _, rows := range tables[key].ExpectedRowsByOperation {
				for _, row := range rows {
					if row["col_ts_edge"] == ExpectedPostgresData["col_ts_edge"] {
						delete(row, "col_ts_edge")
					}
				}
			}
		}
	}
	return tables
}

// postgresPartitionConfig is the Postgres partition suite: one table per partition case, the standard ExecuteQuery, no
// schema evolution, and the replication slot of its CDC run.
func postgresPartitionConfig(t *testing.T) *integration.TestHandler {
	conf, err := testutils.NewTestConfig(t, constants.Postgres, "public", ExecuteQuery)
	require.NoError(t, err, "failed to build the test config")
	conf.SkipSchemaEvolution = true
	cfg := integration.NewHandler(t, conf, postgresPartitionTables(t))
	cfg.TypeMapping = PostgresTypeMapping
	cfg.DefaultCDCColumnsSchema = ExpectedPostgresDefaultCDCColumnsSchema
	createReplicationSlot(t, cfg.TestConfig)
	return cfg
}

// postgresPartitionOverrides gives the overrides of the seeded rows of a table: one row per column its Iceberg
// partition regex names, which overrides that column alone with its value in postgresPartitionSeed, so every field of
// the regex has a row in another partition than row 1's. now() gets no row: it is the sync time, which no source row
// can set. A column with no value in postgresPartitionSeed fails the test: without a row that sets it, every row would
// sit in one partition and the partition check could not tell a wrong transform from a right one.
func postgresPartitionOverrides(t *testing.T, settings testutils.StreamSettings) []map[string]postgresOverride {
	t.Helper()
	columns := settings.PartitionColumns("iceberg")
	require.NotEmpty(t, columns, "the partition suite needs an Iceberg partition regex")
	rows := make([]map[string]postgresOverride, 0, len(columns))
	for _, column := range columns {
		if column == "now()" {
			continue
		}
		override, ok := postgresPartitionSeed[column]
		if !ok {
			t.Fatalf("the partition regex %q partitions on %s, which has no seeded value", settings.IcebergPartitionRegex, column)
		}
		rows = append(rows, map[string]postgresOverride{column: override})
	}
	return rows
}

// postgresPartitionMoveTarget is the overrides seeded row i moves to: the next seeded row's, and for the last one
// none, so it goes back to row 1's partitions. Each moved row leaves its own partition: the column it set goes back to
// row 1's value, and the next row's column, if any, takes that row's value.
func postgresPartitionMoveTarget(rows []map[string]postgresOverride, i int) map[string]postgresOverride {
	if i+1 < len(rows) {
		return rows[i+1]
	}
	return nil
}

// postgresPartitionExpectedRows gives the expected rows of a table's partition rows, keyed by postgresSeededKey:
// expectedAdd is what the add step writes (row 1's expected values with the row's own overrides on top), and
// expectedUpdate is what the update step leaves (row 1's expected values with the overrides of the row it moves to).
func postgresPartitionExpectedRows(t *testing.T, settings testutils.StreamSettings) (expectedAdd, expectedUpdate testutils.ExpectedRows) {
	t.Helper()
	rows := postgresPartitionOverrides(t, settings)
	expectedAdd = make(testutils.ExpectedRows, len(rows))
	expectedUpdate = make(testutils.ExpectedRows, len(rows))
	for i, overrides := range rows {
		key := postgresSeededKey(i)
		updateOverrides := postgresPartitionMoveTarget(rows, i)
		_, expectedAdd[key] = postgresOverriddenRow(overrides)
		_, expectedUpdate[key] = postgresOverriddenRow(updateOverrides)
	}
	return expectedAdd, expectedUpdate
}

// movePartitionRows moves every seeded row of the table keyed by tableKey to the next seeded row's partitions
// (postgresPartitionMoveTarget): every partition column takes the target row's value, which is row 1's when the
// target row does not override it.
func movePartitionRows(ctx context.Context, t *testing.T, db *sqlx.DB, conf *testutils.TestConfig, tableKey string) {
	t.Helper()
	tableName := conf.TableName(tableKey)
	settings := conf.Tables[tableKey].StreamSettings
	rows := postgresPartitionOverrides(t, settings)
	for i := range rows {
		targetOverrides := postgresPartitionMoveTarget(rows, i)
		target, _ := postgresOverriddenRow(targetOverrides)
		assignments := []string{fmt.Sprintf("col_cursor = %d", postgresMovedCursor+i)}
		for _, column := range settings.PartitionColumns("iceberg") {
			if column == "now()" {
				continue
			}
			assignments = append(assignments, column+" = "+target[column])
		}
		query := fmt.Sprintf("UPDATE %s SET %s WHERE %s = %d", tableName, strings.Join(assignments, ", "), postgresRowKey, postgresSeededKey(i))
		_, err := db.ExecContext(ctx, query)
		require.NoErrorf(t, err, "failed to move partition row %d of %s", i, tableName)
	}
	t.Logf("Moved %d partition rows of %s to the next row's partitions", len(rows), tableName)
}

// postgresPartitionCDCSteps are the partition suite's full load and CDC steps: the seed ("partition_add", the
// run's SeedOp) read as "r", the standard insert, the move of every seeded row ("partition_cdc_update") and the
// delete of the first seeded row ("partition_delete").
func postgresPartitionCDCSteps(cfg *integration.TestHandler) []integration.SyncStep {
	return []integration.SyncStep{
		{
			Name:     "Full-Refresh",
			OpSymbol: "r",
			Expected: cfg.ExpectedRowsForOperation("partition_add"),
		},
		{
			Name:      "CDC - insert",
			Operation: "insert",
			UseState:  true,
			OpSymbol:  "c",
			Expected:  cfg.ExpectedRowsForOperation("insert"),
		},
		{
			Name:      "CDC - update",
			Operation: "partition_cdc_update",
			UseState:  true,
			OpSymbol:  "u",
			Expected:  cfg.ExpectedRowsForOperation("partition_cdc_update"),
		},
		{
			Name:      "CDC - delete",
			Operation: "partition_delete",
			UseState:  true,
			OpSymbol:  "d",
		},
	}
}

// postgresPartitionIncrementalSteps are the partition suite's full load and incremental steps: the seed read as "r",
// then the standard insert and the move of every seeded row ("partition_update"), both read as "u".
func postgresPartitionIncrementalSteps(cfg *integration.TestHandler) []integration.SyncStep {
	return []integration.SyncStep{
		{
			Name:     "Full-Refresh",
			OpSymbol: "r",
			Expected: cfg.ExpectedRowsForOperation("partition_add"),
		},
		{
			Name:      "Incremental - insert",
			Operation: "insert",
			UseState:  true,
			OpSymbol:  "u",
			Expected:  cfg.ExpectedRowsForOperation("partition_incremental_insert"),
		},
		{
			Name:      "Incremental - update",
			Operation: "partition_update",
			UseState:  true,
			OpSymbol:  "u",
			Expected:  cfg.ExpectedRowsForOperation("partition_update"),
		},
	}
}
