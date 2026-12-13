package destination

import (
	"errors"
	"fmt"
	"testing"
)

func TestWriteFailure(t *testing.T) {
	err := fmt.Errorf("write: %w", WriteFailure(errors.New("bad value")))
	if WriteFailure(nil) != nil {
		t.Fatal("marking nil must stay nil")
	}
	if !IsWriteFailure(err) {
		t.Fatal("IsWriteFailure lost the marker")
	}
	if IsWriteFailure(errors.New("plain")) {
		t.Fatal("plain error marked")
	}
}
