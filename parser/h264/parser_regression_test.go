package h264

import (
	"bytes"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestParseSpecificInfoRespectsPPSLengthAndResetsOnRepeat(t *testing.T) {
	p := NewParser()

	// Build an AVCDecoderConfigurationRecord for High profile (profile_idc=100)
	// with 4 trailing chroma/bit-depth extension bytes after PPS.
	sps := []byte{0x67, 0x64, 0x00, 0x1f}
	pps := []byte{0x68, 0xee, 0x3c, 0x80}
	trailingHighProfileExt := []byte{0xfd, 0xf8, 0xf8, 0x00}

	var avcc bytes.Buffer
	avcc.Write([]byte{
		0x01, 0x64, 0x00, 0x1f, 0xff,
		0xe1, 0x00, byte(len(sps)),
	})
	avcc.Write(sps)
	avcc.Write([]byte{0x01, 0x00, byte(len(pps))})
	avcc.Write(pps)
	avcc.Write(trailingHighProfileExt)

	require.NoError(t, p.parseSpecificInfo(avcc.Bytes()))
	expected := append(append(append([]byte{0, 0, 0, 1}, sps...), 0, 0, 0, 1), pps...)
	require.Equal(t, expected, p.specificInfo, "trailing extension bytes must not be appended to PPS")

	// Parsing a second sequence header must reset specificInfo instead of appending.
	require.NoError(t, p.parseSpecificInfo(avcc.Bytes()))
	require.Equal(t, expected, p.specificInfo)
}
