package gop

import (
	"testing"

	"github.com/nextpkg/streamd/packet"
	"github.com/stretchr/testify/require"
)

type fakeVideoHdr struct {
	keyframe bool
	seqHdr   bool
	endOfSeq bool
}

func (f fakeVideoHdr) IsKeyFrame() bool       { return f.keyframe }
func (f fakeVideoHdr) IsInterFrame() bool     { return !f.keyframe }
func (f fakeVideoHdr) IsSeqHdr() bool         { return f.seqHdr }
func (f fakeVideoHdr) IsEndOfSeq() bool       { return f.endOfSeq }
func (f fakeVideoHdr) IsCodecAvc() bool       { return true }
func (f fakeVideoHdr) CodecID() uint8         { return 7 }
func (f fakeVideoHdr) CompositionTime() int32 { return 0 }

func TestCacheWriteVideoIgnoresEndOfSequence(t *testing.T) {
	cache := NewCache(1)
	keyPkt := &packet.Packet{Type: packet.PktVideo, Header: fakeVideoHdr{keyframe: true}, Data: []byte{1}}
	eosPkt := &packet.Packet{Type: packet.PktVideo, Header: fakeVideoHdr{keyframe: true, endOfSeq: true}, Data: []byte{2}}

	require.NoError(t, cache.WriteVideo(keyPkt))
	require.NoError(t, cache.WriteVideo(eosPkt))

	// GOP must still contain the real keyframe, not be evicted by EndOfSeq.
	require.Equal(t, 0, cache.Gop.index)
	require.Len(t, cache.Gop.gops[0].packets, 1)
	require.Equal(t, keyPkt, cache.Gop.gops[0].packets[0])
}
