package flv

import (
	"testing"

	"github.com/nextpkg/streamd/base"
	"github.com/nextpkg/streamd/config"
	flvcontainer "github.com/nextpkg/streamd/container/flv"
	"github.com/nextpkg/streamd/packet"
	"github.com/nextpkg/streamd/record/storage"
	"github.com/stretchr/testify/require"
)

func TestFLVRecorderClampsTimestampUnderflowAfterSplit(t *testing.T) {
	dir := t.TempDir()
	recCfg := config.AppRecorder{
		Enable:   true,
		Driver:   config.DriverFs,
		SaveAs:   config.AsFlv,
		SaveMode: config.ModeImmediate,
		Segment:  60,
		SaveTo:   dir,
	}
	info := &base.Info{App: "live", Instance: "underflow", Key: "live/underflow"}
	store := storage.NewStorage(info, &recCfg, storage.NewEvent())
	stream := NewTerminal(info, store)
	defer stream.After()

	// Send AVC sequence header + keyframe at Baseline=1000, then audio with Baseline=980 (< splitPTS=1000).
	avcSeqData := []byte{0x17, 0x00, 0x00, 0x00, 0x00, 0x01, 0x42, 0x00, 0x1e, 0xff, 0xe1, 0x00, 0x04, 0x67, 0x42, 0x00, 0x1e, 0x01, 0x00, 0x02, 0x68, 0xce}
	avcKeyData := []byte{0x17, 0x01, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x02, 0x65, 0x88}
	aacSeqData := []byte{0xaf, 0x00, 0x12, 0x10}
	aacRawData := []byte{0xaf, 0x01, 0x21, 0x10, 0x05}

	demux := flvcontainer.NewDemuxer()
	send := func(pktType int, ts uint32, data []byte) {
		p := &packet.Packet{Type: pktType, TimeStamp: ts, Baseline: ts, Data: data}
		require.NoError(t, demux.Demux(p))
		require.NoError(t, stream.Write(p))
	}

	send(packet.PktVideo, 1000, avcSeqData)
	send(packet.PktAudio, 1000, aacSeqData)
	send(packet.PktVideo, 1000, avcKeyData)
	require.Equal(t, uint32(1000), stream.cache.splitPTS)

	// Audio packet with Baseline < splitPTS must clamp to 0 instead of wrapping to ~49.7 days.
	send(packet.PktAudio, 980, aacRawData)
	require.Less(t, stream.mixer.NextTimestamp(), uint64(10000), "timestamp must not underflow to ~49.7 days")
}
