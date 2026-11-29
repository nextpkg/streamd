package core

import (
	"testing"
	"time"

	"github.com/nextpkg/streamd/base"
	"github.com/nextpkg/streamd/packet"
	"github.com/stretchr/testify/require"
)

func TestHandleControlMsgShortPayloadsDoNotPanic(t *testing.T) {
	conn := &Conn{
		remoteChunkSize:     128,
		remoteWindowAckSize: 2500000,
	}

	cases := []struct {
		name   string
		typeID uint32
		data   []byte
	}{
		{name: "setChunkSize_1byte", typeID: idSetChunkSize, data: []byte{0x01}},
		{name: "setChunkSize_3bytes", typeID: idSetChunkSize, data: []byte{0x01, 0x02, 0x03}},
		{name: "abort_1byte", typeID: idAbortMessage, data: []byte{0x01}},
		{name: "ack_2bytes", typeID: idAck, data: []byte{0x01, 0x02}},
		{name: "windowAckSize_3bytes", typeID: idWindowAckSize, data: []byte{0x01, 0x02, 0x03}},
		{name: "setPeerBandwidth_4bytes", typeID: idSetPeerBandwidth, data: []byte{0x00, 0x00, 0x10, 0x00}},
		{name: "user_1byte", typeID: idUser, data: []byte{0x00}},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cs := &ChunkStream{
				typeID: tc.typeID,
				data:   tc.data,
			}
			require.NotPanics(t, func() {
				require.True(t, conn.handleControlMsg(cs))
			})
		})
	}
}

func TestSetChunkSizeClampsIncomingValue(t *testing.T) {
	conn := &Conn{remoteChunkSize: 128}
	conn.setChunkSize(&ChunkStream{data: []byte{0x02, 0x00, 0x00, 0x00}})
	require.Equal(t, uint32(0xFFFFFF), conn.remoteChunkSize)

	conn.setChunkSize(&ChunkStream{data: []byte{0x00, 0x00, 0x10, 0x00}})
	require.Equal(t, uint32(4096), conn.remoteChunkSize)
}

func TestDeleteStreamMsgShortAndValidArgs(t *testing.T) {
	server := &ConnServer{streamID: 7}

	// 2 and 3 element commands must not panic on cmd[4:].
	require.NotPanics(t, func() {
		err := server.deleteStreamMsg([]interface{}{DeleteStream, float64(0)})
		require.NoError(t, err)
	})
	server.streamID = 7
	require.NotPanics(t, func() {
		err := server.deleteStreamMsg([]interface{}{DeleteStream, float64(0), nil})
		require.NoError(t, err)
	})

	// Invalid stream ID in 4-element command must be rejected by handleDeleteStream.
	server.streamID = 7
	err := server.deleteStreamMsg([]interface{}{DeleteStream, float64(0), nil, float64(99)})
	require.Error(t, err)
	require.Equal(t, uint32(7), server.streamID)

	// Valid 4-element command succeeds and clears streamID.
	err = server.deleteStreamMsg([]interface{}{DeleteStream, float64(0), nil, float64(7)})
	require.NoError(t, err)
	require.Equal(t, uint32(0), server.streamID)
	require.Equal(t, DeleteStream, server.method)
}

type noopTerminal struct {
	*Universal
}

func (n *noopTerminal) Write(*packet.Packet) error { return nil }
func (n *noopTerminal) Name() string               { return "noop" }

func TestFunnelAbortConcurrentNoDeadlock(t *testing.T) {
	for i := 0; i < 100; i++ {
		f := NewFunnel(&noopTerminal{Universal: NewUniversal(&base.Info{App: "live", Instance: "test"})})
		for j := 0; j < 8; j++ {
			_ = f.Write(&packet.Packet{Type: packet.PktVideo})
		}

		done := make(chan struct{})
		go func() {
			defer close(done)
			f.Abort()
			f.Wait()
		}()

		select {
		case <-done:
		case <-time.After(2 * time.Second):
			t.Fatalf("Funnel.Abort deadlocked on iteration %d", i)
		}
	}
}
