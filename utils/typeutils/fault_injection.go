package typeutils

import (
	"regexp"
	"sort"
	"strings"

	"github.com/datazip-inc/olake/types"
)

// FaultDropColumnOnUpdate is FAULT-INJECTION: remove one column. On an update record ("u") of a wide table (more
// than 10 source columns), it drops the first source column in sorted order. DO NOT MERGE.
func FaultDropColumnOnUpdate(data types.Record, opType any) {
	if op, _ := opType.(string); op != "u" {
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
