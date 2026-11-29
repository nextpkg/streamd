package parser

import (
	"bytes"
	"testing"

	"github.com/nextpkg/streamd/packet"
	"github.com/stretchr/testify/require"
)

type testMP3Header struct{}

func (testMP3Header) SoundFormat() uint8 { return 2 }
func (testMP3Header) AACType() uint8     { return 0 }
func (testMP3Header) IsSoundAAC() bool   { return false }
func (testMP3Header) IsSoundMP3() bool   { return true }
func (testMP3Header) IsAACSeqHdr() bool  { return false }

func TestCodecParserWritesMP3Payload(t *testing.T) {
	cp := NewCodecParser()
	frame := []byte{0xff, 0xfb, 0x90, 0x00, 0x11, 0x22}
	var out bytes.Buffer
	err := cp.Parse(&packet.Packet{
		Type:   packet.PktAudio,
		Header: testMP3Header{},
		Media:  frame,
	}, &out)
	require.NoError(t, err)
	require.Equal(t, frame, out.Bytes())
}
