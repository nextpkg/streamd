package core

import (
	"bytes"
	"encoding/binary"
	"net"
	"testing"

	"github.com/nextpkg/goav/amf"
	"github.com/stretchr/testify/require"
)

func TestConnectCommandMsgInvalidPropertyTypesReturnError(t *testing.T) {
	server := &ConnServer{}
	badObjects := []amf.Object{
		{"app": 123.0},
		{"flashVer": 123.0},
		{"swfUrl": true},
		{"tcUrl": 456.0},
		{"fpad": "yes"},
		{"audioCodecs": "aac"},
		{"videoCodecs": "h264"},
		{"videoFunction": "none"},
		{"pageUrl": 789.0},
		{"objectEncoding": "amf0"},
	}
	for _, obj := range badObjects {
		require.NotPanics(t, func() {
			err := server.connectCommandMsg(obj)
			require.Error(t, err)
		})
	}
}

func TestConnClientObjCmdNonStringCodeDoesNotPanic(t *testing.T) {
	for _, cmd := range []string{Connect, Publish} {
		client := &ConnClient{current: cmd}
		require.NotPanics(t, func() {
			err := client.objCmd(amf.Object{"code": 123.0})
			require.Error(t, err)
		})
	}
}

func TestRspConnectSendsWindowAckSizeAsPeerBandwidth(t *testing.T) {
	clientSide, serverSide := net.Pipe()
	defer func() { _ = clientSide.Close() }()
	defer func() { _ = serverSide.Close() }()

	serverConn := NewConn(serverSide, 4096)
	server := &ConnServer{
		conn:          serverConn,
		transactionID: 1,
	}

	errCh := make(chan error, 1)
	go func() {
		errCh <- server.rspConnect(&ChunkStream{csid: 3, streamID: 0})
	}()

	readerConn := NewConn(clientSide, 4096)
	// Message 1: Window Ack Size
	cs1, err := readerConn.getIntactChunk()
	require.NoError(t, err)
	require.Equal(t, uint32(idWindowAckSize), cs1.typeID)

	// Message 2: Set Peer Bandwidth
	cs2, err := readerConn.getIntactChunk()
	require.NoError(t, err)
	require.Equal(t, uint32(idSetPeerBandwidth), cs2.typeID)
	require.GreaterOrEqual(t, len(cs2.data), 5)
	bw := binary.BigEndian.Uint32(cs2.data[:4])
	require.Equal(t, serverConn.windowAckSize, bw)

	// Drain Message 3 (Set Chunk Size) and Message 4 (_result)
	_, err = readerConn.getIntactChunk()
	require.NoError(t, err)
	_, err = readerConn.getIntactChunk()
	require.NoError(t, err)

	require.NoError(t, <-errCh)
}

func TestExtendedCSIDReassemblyAndInterleaving(t *testing.T) {
	clientSide, serverSide := net.Pipe()
	defer func() { _ = clientSide.Close() }()
	defer func() { _ = serverSide.Close() }()

	writerConn := NewConn(clientSide, 4096)
	readerConn := NewConn(serverSide, 4096)

	payload1 := bytes.Repeat([]byte{0x11}, 200) // > 128 default chunk size -> 2 chunks
	payload2 := bytes.Repeat([]byte{0x22}, 200)

	go func() {
		// Write two distinct extended CSIDs (64 and 65) and a 2-byte extended CSID (320)
		// using typeID=20 so writeChunk preserves custom csid values.
		for _, cs := range []*ChunkStream{
			{format: 0, csid: 64, timestamp: 10, length: uint32(len(payload1)), typeID: 20, streamID: 1, data: payload1},
			{format: 0, csid: 65, timestamp: 20, length: uint32(len(payload2)), typeID: 20, streamID: 1, data: payload2},
			{format: 0, csid: 320, timestamp: 30, length: 4, typeID: 20, streamID: 1, data: []byte{1, 2, 3, 4}},
		} {
			_ = cs.writeChunk(writerConn.rw, writerConn.chunkSize)
		}
		_ = writerConn.Flush()
	}()

	cs1, err := readerConn.getIntactChunk()
	require.NoError(t, err)
	require.Equal(t, uint32(64), cs1.csid)
	require.Equal(t, payload1, cs1.data)

	cs2, err := readerConn.getIntactChunk()
	require.NoError(t, err)
	require.Equal(t, uint32(65), cs2.csid)
	require.Equal(t, payload2, cs2.data)

	cs3, err := readerConn.getIntactChunk()
	require.NoError(t, err)
	require.Equal(t, uint32(320), cs3.csid)
	require.Equal(t, []byte{1, 2, 3, 4}, cs3.data)
}

func TestGetDigestRejectsInvalidComplexHandshake(t *testing.T) {
	c1 := make([]byte, 1536)
	// Non-zero version triggers complex handshake, all-zero digest is invalid for both schema0 and schema1.
	c1[4] = 0x09
	digest, err := getDigest(c1, clientFullKey[:30], serverFullKey)
	require.Error(t, err)
	require.Nil(t, digest)
}

func TestFinishPlaybackAndDeleteStreamNoDataRace(t *testing.T) {
	clientSide, serverSide := net.Pipe()
	defer func() { _ = clientSide.Close() }()
	defer func() { _ = serverSide.Close() }()

	// Drain clientSide so server writes don't block.
	go func() {
		buf := make([]byte, 1024)
		for {
			if _, err := clientSide.Read(buf); err != nil {
				return
			}
		}
	}()

	server := NewConnServer(NewConn(serverSide, 4096), 4096)
	server.setMethod(Play)

	done := make(chan struct{})
	go func() {
		defer close(done)
		_ = server.deleteStreamMsg([]interface{}{DeleteStream, float64(0), nil, float64(1)})
	}()
	_ = server.FinishPlayback()
	<-done
}
