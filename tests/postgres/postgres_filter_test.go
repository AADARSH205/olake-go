package postgres

import (
	"testing"

	"github.com/datazip-inc/olake/tests/testutils"
	"github.com/datazip-inc/olake/tests/testutils/integration"
)

// The Postgres filter suite is the one place the Postgres filter cases live: one table per filter, all in one
// catalog, synced through the CDC steps (TestPostgresFilterSync in postgres_test.go: full load, then CDC insert,
// update and delete, on the Iceberg arrow writer and on Parquet). Every table holds the standard rows of the standard
// operations: "add" writes rows 1..5 and row 6, "insert" writes row 7 and row 8, and "cdc_update" rewrites row 1.
// Rows 6 and 8 are the filtered rows (integer 0, char 'x', bool false, a 2021 timestamp; postgresFilteredOverrides);
// each table's settings are the default table's with its own filter.
//
// A table has one of two kinds of filter:
//
//   - a structured filter (filter_config): pushed down to SQL in the full load (pkg/jdbc SQLFilter) and applied in
//     the destination to the rows CDC reads (typeutils.FilterRecords). It keeps the standard rows and drops rows 6
//     and 8 in every step.
//   - a text filter (the catalog's "filter" field, which the product code calls the legacy filter): pushed down to
//     SQL in the full load, where SQLFilter reads every value as text and tells it apart by its form, and not applied
//     in the destination. So the full load drops row 6, and the CDC insert step delivers the filtered row 8 beside
//     row 7.
//
// The suite runs the CDC steps only, and Iceberg on the arrow writer only: the incremental run and the legacy writer
// go through the same filter code (the filter is applied before the writer is chosen), and in an incremental run the
// filtered insert row is not even read, because its cursor is below every other.
//
// Verify requires exactly the expected rows: a row the filter should drop that reaches the destination, or a kept row
// that does not, fails it.

// postgresFilterCase is one filter table: its table key and its filter, which is either a structured filter
// (filter, the filter_config as JSON) or a text filter (textFilter).
type postgresFilterCase struct {
	key        string
	filter     string
	textFilter string
}

// postgresFilterCases are the filter tables of the Postgres suite. The standard rows hold integer 12345, double
// 123.456789, timestamp 2023-01-01 12:00:00.573605, bigint 123456789012345, text 'sample text', bool true and
// cursor = the row number; row 6 and row 8 hold integer 0, char 'x', bool false and a 2021-06-15 timestamp (postgresFilteredOverrides); the
// update sets row 1 to integer 54321, double 987.654321, bigint 123456789012340, text 'updated text', bool false,
// 2024-07-01 dates and a NULL cursor.
var postgresFilterCases = []postgresFilterCase{
	{
		// And, int >=, and a null filter value with = (IS NULL; col_null_stay is null in every row)
		key: "t1",
		filter: `{
			"logical_operator": "And",
			"conditions": [
				{"column": "col_integer", "operator": ">=", "value": 10},
				{"column": "col_null_stay", "operator": "=", "value": null}
			]
		}`,
	},
	{
		// timestamp >, and decimal <=; the timestamp drops rows 6 and 8 (2021)
		key: "t2",
		filter: `{
			"logical_operator": "And",
			"conditions": [
				{"column": "col_timestamp", "operator": ">", "value": "2022-01-01T00:00:00.000+00:00"},
				{"column": "col_decimal", "operator": "<=", "value": 100000000000000}
			]
		}`,
	},
	{
		// Or, bool =, and text =: the bool keeps rows 1..5 and 7, the text keeps the updated row 1
		key: "t3",
		filter: `{
			"logical_operator": "Or",
			"conditions": [
				{"column": "col_bool", "operator": "=", "value": true},
				{"column": "col_text", "operator": "=", "value": "updated text"}
			]
		}`,
	},
	{
		// char !=, and a null filter value with != (IS NOT NULL); the char drops rows 6 and 8 ('x')
		key: "t4",
		filter: `{
			"logical_operator": "And",
			"conditions": [
				{"column": "col_char", "operator": "!=", "value": "x"},
				{"column": "col_text", "operator": "!=", "value": null}
			]
		}`,
	},
	{
		// Or, and a null row value against a filter value: col_null_stay is null in every row, so its condition is
		// false (in SQL, NULL > 1 is NULL) and the integer alone decides (rows 6 and 8 hold 0)
		key: "t5",
		filter: `{
			"logical_operator": "Or",
			"conditions": [
				{"column": "col_integer", "operator": ">=", "value": 10},
				{"column": "col_null_stay", "operator": ">", "value": 1}
			]
		}`,
	},
	{
		// one condition: the single-condition path of the SQL pushdown
		key: "t6",
		filter: `{
			"logical_operator": "And",
			"conditions": [
				{"column": "col_integer", "operator": ">=", "value": 10}
			]
		}`,
	},
	{
		// text filter, one condition, a plain word: written as 'x'; the char drops row 6 in the full load
		key:        "t7",
		textFilter: `col_char != x`,
	},
	{
		// text filter, a number and the word null with = (IS NULL; col_null_stay is null in every row); the number
		// drops row 6 in the full load
		key:        "t8",
		textFilter: `col_integer >= 10 and col_null_stay = null`,
	},
	{
		// text filter, a bool and quoted text: the bool keeps rows 1..5, and neither keeps row 6 in the full load
		key:        "t9",
		textFilter: `col_bool = true or col_text = "updated text"`,
	},
}

// postgresFilterTables builds one complete table per filter case: the default table's settings with the case's
// filter, the destination types before and after the update, and the rows each step expects. A table with a text
// filter also expects the filtered row 8 in the insert step, because a text filter is not applied to the rows CDC
// reads.
func postgresFilterTables() map[string]*testutils.TableSpec {
	tables := make(map[string]*testutils.TableSpec, len(postgresFilterCases))
	for _, filterCase := range postgresFilterCases {
		settings := postgresStreamSettings()
		settings.FilterConfig = filterCase.filter
		settings.TextFilter = filterCase.textFilter
		insertedRows := testutils.RowsOf(ExpectedPostgresData, []any{7})
		if filterCase.textFilter != "" {
			filteredInsertedRow := testutils.RowsOf(ExpectedFilteredData, []any{8})
			insertedRows = insertedRows.Merge(filteredInsertedRow)
		}
		tables[filterCase.key] = &testutils.TableSpec{
			RowKey:                           postgresRowKey,
			DestinationDataTypeSchema:        PostgresToDestinationSchema,
			UpdatedDestinationDataTypeSchema: UpdatedPostgresToDestinationSchema,
			ExpectedRowsByOperation: map[testutils.Operation]testutils.ExpectedRows{
				"add":        testutils.RowsOf(ExpectedPostgresData, testutils.Keys(1, 5)),
				"insert":     insertedRows,
				"update":     testutils.RowsOf(ExpectedUpdatedData, []any{1}),
				"cdc_update": testutils.RowsOf(ExpectedCDCUpdatedData, []any{1}),
			},
			StreamSettings: settings,
		}
	}
	return tables
}

// postgresFilterConfig is the Postgres filter suite: one table per filter case, and the replication slot of its CDC
// run.
func postgresFilterConfig(t *testing.T) *integration.TestHandler {
	cfg := integration.NewHandler(t, postgresTestConfig(t), postgresFilterTables())
	cfg.TypeMapping = PostgresTypeMapping
	cfg.DefaultCDCColumnsSchema = ExpectedPostgresDefaultCDCColumnsSchema
	createReplicationSlot(t, cfg.TestConfig)
	return cfg
}
