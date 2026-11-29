package proxy

import (
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/nextpkg/streamd/config"
	"github.com/stretchr/testify/require"
)

func TestProxyHeadOnNotFoundWithBodyDoesNotDropConnection(t *testing.T) {
	callback := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("custom not found payload"))
	}))
	defer callback.Close()

	proxyConfiguration(t, config.Proxy{
		Prefix:     "/proxy",
		OnNotFound: callback.URL,
	})

	server := Init()
	defer server.Close()

	ts := httptest.NewServer(server)
	defer ts.Close()

	client := &http.Client{Timeout: 3 * time.Second}
	req, err := http.NewRequest(http.MethodHead, ts.URL+"/proxy/hls/live/missing.m3u8", nil)
	require.NoError(t, err)
	resp, err := client.Do(req)
	require.NoError(t, err)
	_ = resp.Body.Close()
	require.Equal(t, http.StatusNotFound, resp.StatusCode)
}
