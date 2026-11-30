package appstate

import (
	"sync"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestForgetConcurrentWithBackgroundFailureDoesNotLeak(t *testing.T) {
	const stream = "live/forget-race"
	const owner = "owner-1"

	for i := range 200 {
		Start("hls", stream, owner, 1, "active")

		var wg sync.WaitGroup
		wg.Add(2)
		go func() {
			defer wg.Done()
			for range 20 {
				ReportBackgroundFailure("hls", stream, owner)
			}
		}()
		go func() {
			defer wg.Done()
			Forget("hls", stream, owner)
		}()
		wg.Wait()

		// Ensure final Forget removes the key cleanly.
		Forget("hls", stream, owner)
		for _, s := range Snapshot() {
			if s.Component == "hls" && s.Stream == stream {
				t.Fatalf("leaked appstate entry on iteration %d", i)
			}
		}
	}
	require.True(t, true)
}
