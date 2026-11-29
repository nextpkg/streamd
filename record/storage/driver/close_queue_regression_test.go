package driver

import (
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

type blockingUploadDriver struct {
	release chan struct{}
	once    sync.Once
	mu      sync.Mutex
	uploads [][]byte
	done    bool
	aborted bool
}

func (d *blockingUploadDriver) Open() error { return nil }

func (d *blockingUploadDriver) Upload(data []byte) error {
	<-d.release
	d.mu.Lock()
	defer d.mu.Unlock()
	cp := make([]byte, len(data))
	copy(cp, data)
	d.uploads = append(d.uploads, cp)
	return nil
}

func (d *blockingUploadDriver) Complete() error {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.done = true
	return nil
}

func (d *blockingUploadDriver) Abort() error {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.aborted = true
	return nil
}

func TestConfigCloseWithFullUploadQueueDoesNotAbortTail(t *testing.T) {
	custom := &blockingUploadDriver{release: make(chan struct{})}
	cfg := NewConfig(custom)
	require.NoError(t, cfg.Open())

	// Fill 1 active upload + all ioChanSize (4) channel slots + 1 non-empty tail buffer.
	fullBlock := make([]byte, blockSize)
	for i := 0; i < ioChanSize+1; i++ {
		require.NoError(t, cfg.Write(fullBlock))
	}
	require.NoError(t, cfg.Write([]byte("tail-bytes")))

	closeErr := make(chan error, 1)
	go func() {
		closeErr <- cfg.Close(true, true)
	}()

	// Release blocked uploads after Close has enqueued/closed.
	time.Sleep(20 * time.Millisecond)
	close(custom.release)

	require.NoError(t, <-closeErr)
	custom.mu.Lock()
	defer custom.mu.Unlock()
	require.True(t, custom.done)
	require.False(t, custom.aborted)
	require.Equal(t, ioChanSize+2, len(custom.uploads))
	require.Equal(t, []byte("tail-bytes"), custom.uploads[len(custom.uploads)-1])
}
