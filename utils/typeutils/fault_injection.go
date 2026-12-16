package typeutils

import (
	"regexp"
	"sort"
	"strings"

	"github.com/datazip-inc/olake/constants"
	"github.com/datazip-inc/olake/types"
)

// FaultDropColumnOnUpdate is FAULT-INJECTION: remove one column. On a CDC update record ("u" with a _cdc_timestamp)
// of a wide table (more than 10 source columns), it drops the first source column in sorted order. CDC update rows
// only (not incremental, which also writes "u" but sets no _cdc_timestamp), so the 2PC and incremental-recovery
// suites stay intact. DO NOT MERGE.
func FaultDropColumnOnUpdate(data types.Record, olakeColumns map[string]any) {
	if op, _ := olakeColumns[constants.OpType].(string); op != "u" {
		return
	}
	// only CDC update rows carry _cdc_timestamp; incremental update rows do not.
	if _, isCDC := olakeColumns[constants.CdcTimestamp]; !isCDC {
		return
	}
	keys := make([]string, 0, len(data))
	for key := range data {
		if !strings.HasPrefix(key, "_") {
			keys = append(keys, key)
		}
	}
	if len(keys) <= 10 {
		return
	}
	sort.Strings(keys)
	delete(data, keys[0])
}

// faultGranularity matches a Parquet partition group with a time granularity, such as {ts,default,DD}.
var faultGranularity = regexp.MustCompile(`,\s*'?(HH|DD|WW|MM|YYYY)'?\s*}`)

// FaultDropLastRow is FAULT-INJECTION: drop one row. It drops the last record of a batch of 5 or more records,
// unless the stream's Parquet partition regex has a time granularity (so the partition suite's granularity tables
// stay intact for the parquet-granularity fault). DO NOT MERGE.
func FaultDropLastRow(records []types.RawRecord, partitionRegex string) []types.RawRecord {
	if len(records) < 5 || faultGranularity.MatchString(partitionRegex) {
		return records
	}
	return records[:len(records)-1]
}
