package integration

import (
	"context"
	"fmt"
	"strings"
	"testing"

	"github.com/datazip-inc/olake/tests/testutils"
)

// RunUpsertIcebergExpectFail seeds the topic with seedOp and asserts the first Arrow Iceberg sync fails with wantErr.
func (th *TestHandler) RunUpsertIcebergExpectFail(t *testing.T, seedOp, wantErr string) {
	ctx := t.Context()

	// the suite's DedupKeys put every stream in upsert mode (see catalogTables)
	th.ResetCatalog(t, "strict_cdc", false)

	if err := th.IcebergWriter(ctx, t, true, func(ctx context.Context, t *testing.T) error {
		testutils.DropIcebergTables(t, th.TableNames(), th.DestinationDB)
		th.ExecuteQuery(ctx, t, th.TestConfig, "drop")
		th.ExecuteQuery(ctx, t, th.TestConfig, "create")
		th.ExecuteQuery(ctx, t, th.TestConfig, seedOp)
		return th.runSyncAndVerify(ctx, t, th.newScenario(), false, "iceberg", "", "c", th.ExpectedData(), true)
	}); err == nil {
		t.Fatalf("sync must fail (%s)", wantErr)
	} else if !strings.Contains(err.Error(), wantErr) {
		t.Fatalf("expected %q, got: %v", wantErr, err)
	}
}

func setStreamUpsert(cfg *testutils.TestConfig, namespace, table string, dedupKeys []string) error {
	if len(dedupKeys) == 0 {
		return fmt.Errorf("upsert mode requires at least one dedup key")
	}
	keys := make([]interface{}, 0, len(dedupKeys))
	for _, k := range dedupKeys {
		keys = append(keys, k)
	}
	return editSelectedStream(cfg, namespace, table, func(entry map[string]interface{}) {
		entry["append_mode"] = false
		entry["dedup_keys"] = keys
	})
}
