package ts

import (
	"bytes"
	"testing"

	"github.com/nextpkg/streamd/packet"
	"github.com/stretchr/testify/require"
)

type testVideoHeader struct {
	keyframe bool
}

func (h testVideoHeader) IsKeyFrame() bool       { return h.keyframe }
func (h testVideoHeader) IsInterFrame() bool     { return !h.keyframe }
func (h testVideoHeader) IsSeqHdr() bool         { return false }
func (h testVideoHeader) IsEndOfSeq() bool       { return false }
func (h testVideoHeader) IsCodecAvc() bool       { return true }
func (h testVideoHeader) CodecID() uint8         { return 7 }
func (h testVideoHeader) CompositionTime() int32 { return 0 }

func TestMuxSmallVideoKeyframesNoPanicAndValidAdaptation(t *testing.T) {
	// Video PES header is 19 bytes (pts != dts) or 14 bytes (pts == dts).
	// Test across all small payload sizes including the former panic window (157..164)
	// and stuffing window (<=156).
	for _, mediaLen := range []int{1, 16, 100, 155, 156, 157, 158, 160, 162, 164, 165, 170, 200} {
		for _, ptsOffset := range []int64{0, 3600} {
			muxer := NewMuxer()
			var buf bytes.Buffer
			payload := bytes.Repeat([]byte{0xab}, mediaLen)
			pkt := &packet.Packet{
				Type:   packet.PktVideo,
				Header: testVideoHeader{keyframe: true},
				Media:  payload,
			}
			dts := int64(90000)
			pts := dts + ptsOffset

			require.NotPanics(t, func() {
				err := muxer.Mux(pkt, dts, pts, &buf)
				require.NoError(t, err)
			}, "mediaLen=%d ptsOffset=%d", mediaLen, ptsOffset)

			raw := buf.Bytes()
			require.NotEmpty(t, raw)
			require.Zero(t, len(raw)%tsPacketLen)

			// Verify first TS packet has valid adaptation field with PCR and PES start code.
			first := raw[:tsPacketLen]
			require.Equal(t, byte(0x47), first[0])
			require.NotZero(t, first[1]&0x40, "PES start indicator must be set")
			require.Equal(t, byte(0x30), first[3]&0x30, "adaptation + payload expected")
			adaptLen := int(first[4])
			require.GreaterOrEqual(t, adaptLen, 7, "PCR adaptation field must be at least 7 bytes")
			require.Equal(t, byte(0x50), first[5], "PCR flag must be set")
			payloadStart := 5 + adaptLen
			require.LessOrEqual(t, payloadStart+3, tsPacketLen)
			// Every stuffing byte after PCR (bytes 12..payloadStart) must be 0xff.
			for j := 12; j < payloadStart; j++ {
				require.Equal(t, byte(0xff), first[j], "mediaLen=%d byte=%d", mediaLen, j)
			}
			// PES packet start code prefix 0x00 0x00 0x01 must immediately follow adaptation field.
			require.Equal(t, []byte{0x00, 0x00, 0x01}, first[payloadStart:payloadStart+3], "mediaLen=%d ptsOffset=%d", mediaLen, ptsOffset)

			// Verify TS resume parser can decode the timestamps from the muxed packet.
			tsMs, err := resumeTimestamp(bytes.NewReader(raw), int64(len(raw)))
			require.NoError(t, err, "mediaLen=%d ptsOffset=%d", mediaLen, ptsOffset)
			require.Greater(t, tsMs, uint32(0))
		}
	}
}

func TestPMTPCRPIDPrefersVideoForAudioVideoStream(t *testing.T) {
	muxer := NewMuxer()
	// Audio + Video: PCR_PID must be 0x0100 (video), not 0x0101 (audio).
	pmtAV := muxer.PMT(packet.PktVideo, packet.PktAudio)
	// PMT header starts after 5-byte TS header (4 bytes + pointer field 0x00).
	// PCR_PID is at PmtHeader[8..9] -> offset 5+8=13, 5+9=14.
	pcrPIDAV := (uint16(pmtAV[13]&0x1f) << 8) | uint16(pmtAV[14])
	require.Equal(t, uint16(videoPID), pcrPIDAV)

	// Audio-only: PCR_PID should be 0x0101 (audio).
	pmtA := muxer.PMT(packet.PktAudio)
	pcrPIDA := (uint16(pmtA[13]&0x1f) << 8) | uint16(pmtA[14])
	require.Equal(t, uint16(audioPID), pcrPIDA)
}

func TestSDTOversizedDescriptorDoesNotPanic(t *testing.T) {
	muxer := NewMuxer()
	oversized := bytes.NewBuffer(bytes.Repeat([]byte{'A'}, 200))
	require.NotPanics(t, func() {
		pkt := muxer.SDT(oversized)
		require.Len(t, pkt, tsPacketLen)
		require.Equal(t, byte(0x47), pkt[0])
	})
}
