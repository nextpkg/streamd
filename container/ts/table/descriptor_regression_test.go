package table

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestDescriptorServiceRejectsOverflow(t *testing.T) {
	d := NewDescriptor()
	err := d.Service(1, strings.Repeat("p", 200), strings.Repeat("s", 100))
	require.Error(t, err)

	err = d.Service(1, "provider", "service")
	require.NoError(t, err)
}
