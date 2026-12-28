package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"testing"

	"github.com/stretchr/testify/require"
)

// An error with no billing.Code answers INTERNAL without its text; the text is
// in the log.
func TestBuildResponse_UntypedErrorDoesNotSendItsText(t *testing.T) {
	var logs bytes.Buffer
	prev := slog.Default()
	slog.SetDefault(slog.New(slog.NewJSONHandler(&logs, nil)))
	t.Cleanup(func() { slog.SetDefault(prev) })

	err := errors.New("dial tcp db.internal:5432: connection refused")
	wire, marshalErr := json.Marshal(buildResponse(nil, err))
	require.NoError(t, marshalErr)

	require.NotContains(t, string(wire), "db.internal")
	require.Contains(t, string(wire), `"INTERNAL"`)
	require.Contains(t, string(wire), internalErrorMessage)
	require.Contains(t, logs.String(), "db.internal:5432")
	require.Equal(t, http.StatusInternalServerError, httpStatusForError(err))
}
