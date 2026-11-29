package flv

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestParseVideoHeaderNegativeCompositionTime(t *testing.T) {
	var tag Tag
	// Keyframe(1)<<4 | AVC(7) = 0x17, AVC NALU = 0x01, CompositionTime = -40 (0xffffd8)
	n, err := tag.parseVideoHeader([]byte{0x17, 0x01, 0xff, 0xff, 0xd8})
	require.NoError(t, err)
	require.Equal(t, 5, n)
	require.Equal(t, int32(-40), tag.CompositionTime())

	var tag2 Tag
	// Positive CompositionTime = +40 (0x000028)
	n, err = tag2.parseVideoHeader([]byte{0x27, 0x01, 0x00, 0x00, 0x28})
	require.NoError(t, err)
	require.Equal(t, 5, n)
	require.Equal(t, int32(40), tag2.CompositionTime())
}
