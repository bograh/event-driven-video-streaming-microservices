package ffmpeg

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestLadderIsCappedAtTheSourceHeight(t *testing.T) {
	require.Equal(t, []Rung{
		{Name: "360p", Width: 640, Height: 360, VideoBitrate: 800_000, MaxRate: 856_000},
		{Name: "720p", Width: 1280, Height: 720, VideoBitrate: 2_800_000, MaxRate: 2_996_000},
		{Name: "1080p", Width: 1920, Height: 1080, VideoBitrate: 5_000_000, MaxRate: 5_350_000},
	}, Ladder(Probe{Width: 1920, Height: 1080}))
	require.Len(t, Ladder(Probe{Width: 1280, Height: 720}), 2)
	require.Equal(t, []Rung{{Name: "360p", Width: 640, Height: 360, VideoBitrate: 800_000, MaxRate: 856_000}},
		Ladder(Probe{Width: 854, Height: 480}))
}

func TestASourceBelow360pGetsOneRenditionAtItsOwnEvenSize(t *testing.T) {
	require.Equal(t, []Rung{{Name: "240p", Width: 320, Height: 240, VideoBitrate: 800_000, MaxRate: 856_000}},
		Ladder(Probe{Width: 320, Height: 240}))
	require.Equal(t, []Rung{{Name: "180p", Width: 320, Height: 180, VideoBitrate: 800_000, MaxRate: 856_000}},
		Ladder(Probe{Width: 321, Height: 181}))
}

func TestPortraitWidthsAreEven(t *testing.T) {
	ladder := Ladder(Probe{Width: 1080, Height: 1920})
	require.Len(t, ladder, 3)
	for _, r := range ladder {
		require.Zero(t, r.Width%2, r.Name)
	}
	require.Equal(t, 202, ladder[0].Width) // 1080 × 360 / 1920 = 202.5
}

func TestBandwidthAddsAudioWhenPresent(t *testing.T) {
	r := Rung{MaxRate: 856_000}
	require.Equal(t, 856_000, r.Bandwidth(false))
	require.Equal(t, 984_000, r.Bandwidth(true))
}
