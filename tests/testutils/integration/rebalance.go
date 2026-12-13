package integration

import (
	"testing"

	"github.com/datazip-inc/olake/tests/testutils/constants"
)

// TestRebalance syncs a bulk Kafka topic across a consumer group rebalance and checks that every
// message lands once, with its data: a consumer that resumes from the wrong offset shows up as
// duplicates or a wrong row count. "insert_rebalance" seeds the topic with
// constants.RebalanceMessageCount messages and starts the consumer that forces the rebalance;
// "stop_rebalance" stops it before the resumed sync, so it cannot hold partitions. It runs on the
// arrow writer only: one pass over the bulk topic is enough.
func (th *TestHandler) TestRebalance(t *testing.T) {
	t.Run("Sync", func(t *testing.T) {
		rebalanceSteps := []SyncStep{
			{
				Name:      "CDC - first rebalance sync",
				Operation: "",
				UseState:  false,
				OpSymbol:  "c",
				Expected:  th.ExpectedData(),
			},
			{
				Name:               "CDC - second rebalance sync",
				Operation:          "stop_rebalance",
				UseState:           true,
				OpSymbol:           "c",
				Expected:           th.ExpectedData(),
				VerifyNoDuplicates: true,
				ExpectedRowCount:   constants.RebalanceMessageCount,
			},
		}
		th.TestCommonSync(t, []SyncRun{
			{
				Mode:      "strict_cdc",
				SeedOp:    "insert_rebalance",
				Iceberg:   rebalanceSteps,
				ArrowOnly: true,
			},
		})

		th.ExecuteQuery(t.Context(), t, th.TestConfig, "drop")
		t.Logf("%s rebalance test cleanup", th.Driver)
	})
}
