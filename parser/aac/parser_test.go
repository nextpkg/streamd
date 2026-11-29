package aac

import (
	"bytes"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestAACRejectsExtensionSampleRateWithoutSettingGotSpecific(t *testing.T) {
	p := NewParser()
	// objectType=2 (00010), sampleRateIndex=0xf (1111), channel=2 (0010):
	// byte0 = (2<<3) | (0xf>>1) = 0x17, byte1 = (0xf<<7) | (2<<3) = 0x90
	err := p.Parse([]byte{0x17, 0x90}, 0, &bytes.Buffer{})
	require.Error(t, err)
	require.False(t, p.gotSpecific)

	// Subsequent raw AAC frame must fail because no valid sequence header was accepted.
	err = p.Parse([]byte{0x01, 0x02, 0x03}, 1, &bytes.Buffer{})
	require.Error(t, err)
}
