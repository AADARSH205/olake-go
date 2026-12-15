package postgres

import "testing"

func TestZZTwo(t *testing.T) {
	tables := postgresNormalizationOffTables()
	u, p := tables["unpartitioned"], tables["partitioned"]
	if len(tables) != 2 || u == nil || p == nil || u.IcebergPartitionRegex != "" || u.ParquetPartitionRegex != "" || p.IcebergPartitionRegex == "" || p.ParquetPartitionRegex == "" || u.NormalizationEnabled() || p.NormalizationEnabled() {
		t.Fatalf("bad tables")
	}
}
