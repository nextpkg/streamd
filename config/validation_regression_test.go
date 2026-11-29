package config

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestStaticPushPullPreserveQueryAndTrimSlash(t *testing.T) {
	app := App{
		StaticPush: []string{
			"rtmp://origin/live?token=abc",
			"rtmp://origin/live/",
			"rtmp://origin/live",
		},
		StaticPull: []string{
			"rtmp://origin/live?token=xyz",
			"rtmp://origin/live/",
		},
	}

	require.Equal(t, []string{
		"rtmp://origin/live/stream1?token=abc",
		"rtmp://origin/live/stream1",
		"rtmp://origin/live/stream1",
	}, app.StaticPushList("stream1"))

	require.Equal(t, []string{
		"rtmp://origin/live/stream1?token=xyz",
		"rtmp://origin/live/stream1",
	}, app.StaticPullList("stream1"))
}

func TestFinderCheckValidatesAdviceWithoutHTTPAdvice(t *testing.T) {
	f := Finder{
		Advice:   "rtmp://10.0.0.1:1935/live",
		Interval: 5,
		Expire:   15,
	}
	require.Error(t, f.check())

	valid := Finder{
		Advice:   "10.0.0.1:1935",
		Interval: 5,
		Expire:   15,
	}
	require.NoError(t, valid.check())
}
