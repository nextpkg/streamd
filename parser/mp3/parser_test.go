package mp3

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestMP3ParseSamplingFrequencyBits(t *testing.T) {
	p := NewParser()
	// Byte 2 bits 3..2 = sampling_frequency, bit 1 = padding:
	// 44.1 kHz (00) with padding=1 -> 0x02
	require.NoError(t, p.Parse([]byte{0xff, 0xfb, 0x02}))
	require.Equal(t, 44100, p.SampleRate())

	// 48 kHz (01) with padding=0 -> 0x04
	require.NoError(t, p.Parse([]byte{0xff, 0xfb, 0x04}))
	require.Equal(t, 48000, p.SampleRate())

	// 48 kHz (01) with padding=1 -> 0x06
	require.NoError(t, p.Parse([]byte{0xff, 0xfb, 0x06}))
	require.Equal(t, 48000, p.SampleRate())

	// 32 kHz (10) with padding=0 -> 0x08
	require.NoError(t, p.Parse([]byte{0xff, 0xfb, 0x08}))
	require.Equal(t, 32000, p.SampleRate())

	// Reserved (11) -> 0x0c must error
	require.Error(t, p.Parse([]byte{0xff, 0xfb, 0x0c}))
}
