package item

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestDiscontinuitySequenceIncrementedOnEviction(t *testing.T) {
	cache := NewTsItemCache(2)
	cache.SetItem("1", NewTsItem("live/1.ts", 2000, 1, []byte{1}))
	cache.MarkLive(true)
	cache.SetItem("2", NewTsItem("live/2.ts", 2000, 2, []byte{2}))

	// Discontinuity segment "2" is still in window: no discontinuity sequence header needed yet.
	m3u8 := string(cache.GenerateM3u8())
	require.Contains(t, m3u8, "#EXT-X-DISCONTINUITY\n")
	require.NotContains(t, m3u8, "#EXT-X-DISCONTINUITY-SEQUENCE:")

	// Push 2 more segments so "1" and "2" (with discontinuity=true) roll out of the window.
	cache.SetItem("3", NewTsItem("live/3.ts", 2000, 3, []byte{3}))
	cache.SetItem("4", NewTsItem("live/4.ts", 2000, 4, []byte{4}))

	m3u8 = string(cache.GenerateM3u8())
	require.True(t, strings.Contains(m3u8, "#EXT-X-DISCONTINUITY-SEQUENCE:1\n"), "got:\n%s", m3u8)
}
