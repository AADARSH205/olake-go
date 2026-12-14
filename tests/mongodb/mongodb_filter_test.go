package mongodb

import (
	"testing"

	"github.com/datazip-inc/olake/tests/testutils"
	"github.com/datazip-inc/olake/tests/testutils/integration"
)

// The MongoDB filter suite is the one place the MongoDB filter cases live: one table per filter, all in one catalog,
// synced through the CDC steps (TestMongodbFilterSync in mongodb_test.go: full load, then CDC insert, update and
// delete, on the Iceberg arrow writer and on Parquet). Every table holds the standard documents of the standard
// operations: "add" writes documents 1..5 and the filtered document 999, "insert" writes document 6 and another
// filtered document 999, and "cdc_update" rewrites document 1. Each table's settings are the default table's with its
// own filter.
//
// A table has one of two kinds of filter:
//
//   - a structured filter (filter_config): pushed down in the full load (buildFilter and buildMongoCondition in
//     drivers/mongodb/internal/backfill.go) and applied in the destination to the documents CDC reads
//     (typeutils.FilterRecords). It keeps the standard documents and drops the filtered ones in every step.
//   - a text filter (the catalog's "filter" field, which the product code calls the legacy filter): pushed down in
//     the full load, where buildMongoCondition reads every value as text and tells it apart by its form, and not
//     applied in the destination. So the full load drops the filtered document, and the CDC insert step delivers the
//     filtered document it writes beside document 6.
//
// The suite runs the CDC steps only, and Iceberg on the arrow writer only: the incremental run and the legacy writer
// go through the same filter code (the filter is applied before the writer is chosen), and in an incremental run the
// filtered insert document is not even read, because its cursor is below every other.
//
// The cases are MongoDB's own: its pushdown is not the SQL one the Postgres filter suite checks. The destination
// filter is the same code for every source, and the Postgres suite covers its operators and null handling.

// mongodbFilterCase is one filter table: its table key and its filter, which is either a structured filter (filter,
// the filter_config as JSON) or a text filter (textFilter).
type mongodbFilterCase struct {
	key        string
	filter     string
	textFilter string
}

// mongodbFilterCases are the filter tables of the MongoDB suite. The structured filters cover the branches of the
// pushdown that the default filter (And, a float, a timestamp string) leaves out: Or, a plain string, a bool, one
// condition, and an _id given as 24 characters, hex (an ObjectID) and not hex (text). The text filters cover the
// seven value forms of a text filter; a text filter holds at most two conditions, so they take four tables. Every
// filter drops the filtered documents (id 999: name_varchar "filtered_val", id_bool true, id_int 0, id_double
// 500234.123 or 50.123, a 2021 or June 2022 id_timestamp) wherever it is applied.
var mongodbFilterCases = []mongodbFilterCase{
	{
		// Or, a plain string (not a time, so it stays a string) and a bool: name_varchar keeps documents 1..6,
		// id_bool false keeps the updated document 1; the filtered documents hold another name_varchar and id_bool true
		key: "or_string_bool",
		filter: `{
			"logical_operator": "Or",
			"conditions": [
				{"column": "name_varchar", "operator": "=", "value": "varchar_val"},
				{"column": "id_bool", "operator": "=", "value": false}
			]
		}`,
	},
	{
		// one condition; the filtered documents' timestamps (2021-06-15, 2022-06-15) fall before the bound
		key: "single_condition",
		filter: `{
			"logical_operator": "And",
			"conditions": [
				{"column": "id_timestamp", "operator": ">=", "value": "2022-07-01T15:30:00.000+00:00"}
			]
		}`,
	},
	{
		// _id as a 24 character hex string: the pushdown turns it into an ObjectID, which no document has; the
		// timestamp drops the filtered documents
		key: "object_id",
		filter: `{
			"logical_operator": "And",
			"conditions": [
				{"column": "_id", "operator": "!=", "value": "000000000000000000000000"},
				{"column": "id_timestamp", "operator": ">=", "value": "2022-07-01T15:30:00.000+00:00"}
			]
		}`,
	},
	{
		// _id as 24 characters that are not hex: the pushdown cannot turn it into an ObjectID and compares it as
		// text, which no document has; the timestamp drops the filtered documents
		key: "id_not_hex",
		filter: `{
			"logical_operator": "And",
			"conditions": [
				{"column": "_id", "operator": "!=", "value": "zzzzzzzzzzzzzzzzzzzzzzzz"},
				{"column": "id_timestamp", "operator": ">=", "value": "2022-07-01T15:30:00.000+00:00"}
			]
		}`,
	},
	{
		// text filter: the word null, and a plain word; the plain word drops the filtered document in the full load
		key:        "text_null_and_word",
		textFilter: `id_nil = null and name_varchar = varchar_val`,
	},
	{
		// text filter: _id as 24 hex characters (an ObjectID no document has), and a quoted time; the time drops the
		// filtered document in the full load
		key:        "text_object_id_and_time",
		textFilter: `_id != "000000000000000000000000" and id_timestamp >= "2022-07-01T15:30:00.000+00:00"`,
	},
	{
		// text filter: a bool and an integer; the integer drops the filtered document in the full load
		key:        "text_bool_and_integer",
		textFilter: `id_bool = true and id_int >= 10`,
	},
	{
		// text filter: one condition, a decimal number; it drops the filtered document in the full load
		key:        "text_decimal_number",
		textFilter: `id_double < 239834.89`,
	},
}

// mongodbFilterTables builds one complete table per filter case: the default table's settings with the case's
// filter, the destination types before and after the update, and the rows each step expects. A table with a text
// filter also expects the filtered document 999 in the insert step, because a text filter is not applied to the
// documents CDC reads.
func mongodbFilterTables() map[string]*testutils.TableSpec {
	tables := make(map[string]*testutils.TableSpec, len(mongodbFilterCases))
	for _, filterCase := range mongodbFilterCases {
		settings := mongodbStreamSettings()
		settings.FilterConfig = filterCase.filter
		settings.TextFilter = filterCase.textFilter
		spec := &testutils.TableSpec{
			DestinationDataTypeSchema:        MongoToDestinationSchema,
			UpdatedDestinationDataTypeSchema: UpdatedMongoToDestinationSchema,
			StreamSettings:                   settings,
		}
		setMongoExpectedRows(spec)
		if filterCase.textFilter != "" {
			// the filtered document 999 of the insert step, from the overrides it is written with
			_, filteredRow := mongodbOverriddenDocument(999, mongodbFilteredInsertOverrides)
			filteredInsertRows := testutils.ExpectedRows{999: filteredRow}
			spec.ExpectedRowsByOperation["insert"] = spec.ExpectedRowsByOperation["insert"].Merge(filteredInsertRows)
		}
		tables[filterCase.key] = spec
	}
	return tables
}

// mongodbFilterConfig is the MongoDB filter suite: one table per filter case, all in one catalog.
func mongodbFilterConfig(t *testing.T) *integration.TestHandler {
	cfg := integration.NewHandler(t, mongodbTestConfig(t), mongodbFilterTables())
	cfg.TypeMapping = MongoTypeMapping()
	cfg.ParquetTypeMapping = MongoParquetTypeMapping()
	cfg.DefaultCDCColumnsSchema = ExpectedMongoDBDefaultCDCColumnsSchema
	return cfg
}
