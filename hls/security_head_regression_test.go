package hls

import (
	"bytes"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/nextpkg/streamd/base"
	"github.com/nextpkg/streamd/config"
	"github.com/nextpkg/streamd/container/ts"
	"github.com/nextpkg/streamd/hls/item"
	"github.com/nextpkg/streamd/rtmp/core"
	"github.com/stretchr/testify/require"
)

func newTestHLSStream(info *base.Info, param *config.AppHLS) *Stream {
	buf := bytes.NewBuffer(nil)
	s := &Stream{
		Universal:  core.NewUniversal(info),
		stop:       make(chan struct{}),
		ts:         buf,
		cache:      &cache{},
		m3u8:       item.NewTsItemCache(param.PlaylistLength),
		mixer:      ts.NewMixer(buf),
		fragment:   base.NewFragment(param.Fragment),
		param:      param,
		signatures: config.NewSignatureSet(param.SecureKey, param.SecureTTL),
	}
	s.setActive(param.Enable)
	return s
}

func TestHLSSignatureNotBypassedBySpecialInstanceNames(t *testing.T) {
	for _, instance := range []string{"cam:1", "foo#bar", "foo?bar", "foo%ZZ"} {
		t.Run(instance, func(t *testing.T) {
			param := &config.AppHLS{
				Enable:         true,
				Fragment:       4,
				PlaylistLength: 3,
				SecureKey:      "secret-key",
				SecureTTL:      60,
			}
			info := &base.Info{
				App:      "live",
				Instance: instance,
				Key:      "live/" + instance,
			}
			stream := newTestHLSStream(info, param)
			stream.ts.Write([]byte{0x47, 0x40, 0x00, 0x10})
			stream.hasMedia = true
			stream.flush()

			seg := stream.m3u8.GetAvailableItem("0")
			require.NotNil(t, seg)
			require.True(t, seg.RequiresSignature(), "instance %q must still require signature", instance)

			server := &Server{}
			funnel := core.NewFunnel(stream)
			defer func() {
				stream.Close()
				funnel.Close()
				funnel.Wait()
			}()
			server.conn.Store(info.Key, funnel)

			// Request without token must be rejected with 403.
			rec := httptest.NewRecorder()
			req := httptest.NewRequest(http.MethodGet, "/hls/live/placeholder/0.ts", nil)
			req.SetPathValue("app", "live")
			req.SetPathValue("ins", instance)
			req.SetPathValue("file", "0.ts")
			server.handleTS(rec, req)
			require.Equal(t, http.StatusForbidden, rec.Code)
		})
	}
}

func TestHLSHeadRequestsReturnHeadersWithoutDroppingConnection(t *testing.T) {
	param := &config.AppHLS{
		Enable:         true,
		Fragment:       4,
		PlaylistLength: 3,
	}
	info := &base.Info{
		App:      "live",
		Instance: "sample",
		Key:      "live/sample",
	}
	stream := newTestHLSStream(info, param)
	stream.m3u8.SetItem("0", item.NewTsItem("sample/0.ts", 4000, 0, []byte{0x47, 1, 2, 3}))
	stream.m3u8.SetItem("1", item.NewTsItem("sample/1.ts", 4000, 1, []byte{0x47, 1, 2, 3}))

	server := &Server{}
	funnel := core.NewFunnel(stream)
	defer func() {
		stream.Close()
		funnel.Close()
		funnel.Wait()
	}()
	server.conn.Store(info.Key, funnel)
	mux := server.Init(http.NewServeMux())

	srv := httptest.NewServer(mux)
	defer srv.Close()

	client := &http.Client{Timeout: 3 * time.Second}

	for _, tc := range []struct {
		path   string
		status int
	}{
		{"/hls/live/sample.m3u8", http.StatusOK},
		{"/hls/live/sample/0.ts", http.StatusOK},
		{"/hls/live/sample/999.ts", http.StatusNotFound},
		{"/hls/live/missing.m3u8", http.StatusNotFound},
	} {
		req, err := http.NewRequest(http.MethodHead, srv.URL+tc.path, nil)
		require.NoError(t, err)
		resp, err := client.Do(req)
		require.NoError(t, err, "HEAD %s should not drop connection", tc.path)
		_ = resp.Body.Close()
		require.Equal(t, tc.status, resp.StatusCode, "HEAD %s", tc.path)
	}
}

func TestHLSDiscontinuityDoesNotFlushZeroDurationHeaderOnlySegment(t *testing.T) {
	param := &config.AppHLS{
		Enable:         true,
		Fragment:       4,
		PlaylistLength: 3,
	}
	info := &base.Info{App: "live", Instance: "disc", Key: "live/disc"}
	stream := newTestHLSStream(info, param)

	// Discontinuity writes SDT/PAT/PMT into s.ts without any media packets.
	stream.Discontinuity()
	// Flushing before any media arrives must not emit a 0-duration segment.
	stream.flush()
	require.False(t, stream.m3u8.HasItems())
}
