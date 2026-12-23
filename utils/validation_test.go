package utils

import (
	"testing"

	"github.com/go-playground/validator/v10"
	"github.com/stretchr/testify/require"
)

func TestValidateInvalidInput(t *testing.T) {
	type config struct {
		Host string `json:"server_host" validate:"required"`
	}
	var missing *config
	var invalid *validator.InvalidValidationError
	require.ErrorAs(t, Validate(missing), &invalid)
	require.ErrorAs(t, Validate(42), &invalid)

	// Field errors should still be translated using the public config key.
	require.ErrorContains(t, Validate(config{}), "server_host is a required field")
	require.NoError(t, Validate(config{Host: "localhost"}))
}
