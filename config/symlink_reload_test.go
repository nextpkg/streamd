package config

import (
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestManagerReloadsAcrossSymlinkSwap(t *testing.T) {
	dir := t.TempDir()
	v1 := filepath.Join(dir, "v1.yaml")
	v2 := filepath.Join(dir, "v2.yaml")
	link := filepath.Join(dir, "streamd.yaml")

	cfg1 := "log_level: info\nhttp:\n  addr: 127.0.0.1:8080\nrtmp:\n  addr: 127.0.0.1:1935\n"
	cfg2 := "log_level: debug\nhttp:\n  addr: 127.0.0.1:8080\nrtmp:\n  addr: 127.0.0.1:1935\n"
	require.NoError(t, os.WriteFile(v1, []byte(cfg1), 0o600))
	require.NoError(t, os.WriteFile(v2, []byte(cfg2), 0o600))
	require.NoError(t, os.Symlink(v1, link))

	prev := Get()
	defer func() {
		if prev != nil {
			current.Store(prev)
		}
	}()

	manager, err := NewManager(t.Context(), link)
	require.NoError(t, err)
	defer func() { Get().Revoke() }()
	require.Equal(t, uint64(1), manager.Version())
	require.Equal(t, "info", Get().LogLevel)

	// Atomically swap symlink to v2 and remove v1 (mimicking K8s ConfigMap rotation).
	tmpLink := filepath.Join(dir, "streamd.yaml.tmp")
	require.NoError(t, os.Symlink(v2, tmpLink))
	require.NoError(t, os.Rename(tmpLink, link))
	require.NoError(t, os.Remove(v1))

	require.NoError(t, manager.Reload())
	require.Equal(t, uint64(2), manager.Version())
	require.Equal(t, "debug", Get().LogLevel)

	// Also verify Watch detects subsequent atomic symlink swap.
	v3 := filepath.Join(dir, "v3.yaml")
	cfg3 := "log_level: warn\nhttp:\n  addr: 127.0.0.1:8080\nrtmp:\n  addr: 127.0.0.1:1935\n"
	require.NoError(t, os.WriteFile(v3, []byte(cfg3), 0o600))

	watchErr := make(chan error, 1)
	go func() { watchErr <- manager.Watch(t.Context()) }()
	<-manager.watchReady

	require.NoError(t, os.Symlink(v3, tmpLink))
	time.Sleep(50 * time.Millisecond)
	require.NoError(t, os.Rename(tmpLink, link))

	require.Eventually(t, func() bool {
		return manager.Version() == 3 && Get().LogLevel == "warn"
	}, 3*time.Second, 25*time.Millisecond)
}
