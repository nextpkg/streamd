package console

import (
	"bytes"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/nextpkg/streamd/config"
	"github.com/stretchr/testify/require"
)

func TestRelayRejectsOversizedRequestBody(t *testing.T) {
	cfg := config.Get()
	prevEnable := cfg.Console.EnableRelay
	cfg.Console.EnableRelay = true
	defer func() { cfg.Console.EnableRelay = prevEnable }()

	srv := &Server{}
	// 2 MiB form body exceeds the 1 MiB MaxBytesReader limit.
	body := bytes.Repeat([]byte("a"), 2<<20)
	req := httptest.NewRequest(http.MethodPost, "/admin/relay/start", bytes.NewReader(body))
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	req.SetPathValue("action", "start")
	rec := httptest.NewRecorder()

	srv.relay(rec, req)
	require.Equal(t, http.StatusBadRequest, rec.Code)
}
