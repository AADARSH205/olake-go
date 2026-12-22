package driver

import (
	"database/sql"
	"fmt"
	"math"
	"slices"
	"strings"

	"github.com/datazip-inc/olake/types"
	"github.com/datazip-inc/olake/utils"
	"github.com/datazip-inc/olake/utils/typeutils"
)

// maxInt32BitWidth is the widest BIT column carried as int32: 3 bytes
const maxInt32BitWidth = 24

// mysqlTypeToDataTypes returns the mapping of MySQL data types to internal data types for the state
// version this sync is pinned at
func mysqlTypeToDataTypes() map[string]types.DataType {
	binaryTypeMapping := types.Binary
	if !utils.IsBinarySupported() {
		binaryTypeMapping = types.String
	}
	dateTypeMapping := types.Date
	datetimeTypeMapping := types.DateTime
	if !utils.IsFixedTimeSupported() {
		dateTypeMapping, datetimeTypeMapping = types.Timestamp, types.Timestamp
	}
	return map[string]types.DataType{
		// Integer types
		"tinyint":            types.Int32,
		"smallint":           types.Int32,
		"mediumint":          types.Int32,
		"int":                types.Int32,
		"integer":            types.Int32,
		"unsigned int":       types.Int64,
		"unsigned integer":   types.Int64,
		"unsigned smallint":  types.Int32,
		"unsigned tinyint":   types.Int32,
		"unsigned mediumint": types.Int32,
		"unsigned bigint":    types.Int64,
		"bit":                types.Int32,
		"bigint":             types.Int64,

		// Floating point types
		"float":  types.Float32,
		"real":   types.Float32,
		"double": types.Float64,

		// Can handle up to 15 significant digits accurately (e.g., DECIMAL(15,2) or DECIMAL(15,7))
		// Values with 16 digits may have minor rounding. Beyond 16 (from 17) digits will have precision loss.
		"numeric": types.Float64,
		"decimal": types.Float64,

		// String types
		"char":       types.String,
		"varchar":    types.String,
		"tinytext":   types.String,
		"text":       types.String,
		"mediumtext": types.String,
		"longtext":   types.String,

		// Binary types
		"binary":     binaryTypeMapping,
		"varbinary":  binaryTypeMapping,
		"tinyblob":   binaryTypeMapping,
		"blob":       binaryTypeMapping,
		"mediumblob": binaryTypeMapping,
		"longblob":   binaryTypeMapping,

		// Date and time types: DATE and DATETIME carry no zone, TIMESTAMP is an instant
		"date":      dateTypeMapping,
		"timestamp": types.Timestamp,
		"datetime":  datetimeTypeMapping,
		"year":      types.Int64,

		// TIME can be an elapsed time past 24 hours, so it stays a string
		"time": types.String,

		// JSON type
		"json": types.String,
		// Enum and Set types
		"enum": types.String,
		"set":  types.String,

		// Geometry types
		"geometry":           types.String,
		"point":              types.String,
		"linestring":         types.String,
		"polygon":            types.String,
		"multipoint":         types.String,
		"multilinestring":    types.String,
		"multipolygon":       types.String,
		"geometrycollection": types.String,
	}
}

// resolveColumnType returns the type a column carries once its declared length, precision and scale are known:
// a BINARY(n) column the mapping carries as bytes always holds exactly n bytes, so it resolves to
// fixed_binary(n), and a DECIMAL(p,s) to the type NumericOf gives it.
func resolveColumnType(dataType string, dataMaxLength, precision, scale sql.NullInt64, mapped types.DataType) types.DataType {
	switch {
	case dataType == "decimal" && precision.Valid && scale.Valid:
		return types.NumericOf(precision.Int64, scale.Int64)
	case dataType != "binary" || dataMaxLength.Int64 == 0 || mapped != types.Binary:
		return mapped
	default:
		return types.FixedBinaryOf(int(dataMaxLength.Int64))
	}
}

// bitType returns the type the values of a BIT column of width bits are read as: int64 when MySQL stores it in 4 or
// more bytes, int32 otherwise. The byte count decides, as a SELECT returns the stored bytes without the declared width.
// Older state reads every BIT column as int32. Discover never reads the state, so it reports int32 at every width,
// as it does for INT UNSIGNED, and the writers widen the column from its values.
func bitType(width int64) types.DataType {
	if width > maxInt32BitWidth && utils.IsExactIntSupported() {
		return types.Int64
	}
	return types.Int32
}

// reformatBit returns a BIT value as a number: a SELECT returns it as big-endian bytes, the binlog as an int64
// with its width in columnType, such as BIT(32).
// TODO: olake has no uint64 data type, so BIT(64) above MaxInt64 stays wrapped negative.
func reformatBit(value any, columnType string) (any, error) {
	raw, isBytes := value.([]byte)
	if !isBytes {
		var width int64
		if _, err := fmt.Sscanf(strings.ToLower(columnType), "bit(%d)", &width); err != nil {
			return nil, fmt.Errorf("failed to read the width of column type %s: %w", columnType, err)
		}
		return typeutils.ReformatValue(bitType(width), value)
	}

	if len(raw) > 8 {
		return nil, fmt.Errorf("failed to read a BIT value of %d bytes", len(raw))
	}
	var number uint64
	for _, b := range raw {
		number = number<<8 | uint64(b)
	}
	olakeType := bitType(int64(len(raw)) * 8)
	// Older state could not read these bytes at all, so a number too big for its int32 column fails, never wraps
	if olakeType == types.Int32 && number > math.MaxInt32 {
		return nil, fmt.Errorf("BIT value %d does not fit the int32 column this job's state version keeps", number)
	}
	return typeutils.ReformatValue(olakeType, int64(number))
}

// mysqlColumnTypeName names a DECIMAL column by its precision and scale, so its values read as a decimal.
// unsignedDecimals are the UNSIGNED ones, whose precision go-sql-driver reports a digit short.
func mysqlColumnTypeName(unsignedDecimals []string) func(colType *sql.ColumnType) string {
	return func(colType *sql.ColumnType) string {
		name := colType.DatabaseTypeName()
		precision, scale, ok := colType.DecimalSize()
		if !ok || name != "DECIMAL" {
			return name
		}
		if slices.Contains(unsignedDecimals, colType.Name()) {
			precision++ // go-sql-driver counts a sign digit mysql leaves out of an UNSIGNED DECIMAL
		}
		return typeutils.DecimalColumnType(name, precision, scale)
	}
}
