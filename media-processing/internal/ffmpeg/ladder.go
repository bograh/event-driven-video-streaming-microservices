package ffmpeg

import (
	"fmt"
	"math"
)

// AudioBitrate is the AAC bitrate in every rendition (ADR-0098).
const AudioBitrate = 128_000

// Rung is one rendition of the ladder. Bitrates are in bits per second.
type Rung struct {
	Name         string
	Width        int
	Height       int
	VideoBitrate int
	MaxRate      int
}

// Bandwidth is the peak bandwidth reported for the rendition: its max rate plus audio.
func (r Rung) Bandwidth(hasAudio bool) int {
	if hasAudio {
		return r.MaxRate + AudioBitrate
	}
	return r.MaxRate
}

// The fixed ladder (ADR-0098).
var standard = []Rung{
	{Name: "360p", Height: 360, VideoBitrate: 800_000, MaxRate: 856_000},
	{Name: "720p", Height: 720, VideoBitrate: 2_800_000, MaxRate: 2_996_000},
	{Name: "1080p", Height: 1080, VideoBitrate: 5_000_000, MaxRate: 5_350_000},
}

// Ladder returns the renditions for a source: the standard rungs up to the source height, or one rung
// at the source's own size if it is below 360p (ADR-0045, ADR-0098). Widths keep the aspect ratio and
// are even, as H.264 4:2:0 requires.
func Ladder(p Probe) []Rung {
	var out []Rung
	for _, r := range standard {
		if r.Height <= p.Height {
			r.Width = even(float64(p.Width) * float64(r.Height) / float64(p.Height))
			out = append(out, r)
		}
	}
	if len(out) == 0 {
		r := standard[0]
		r.Width, r.Height = even(float64(p.Width)), even(float64(p.Height))
		r.Name = fmt.Sprintf("%dp", r.Height)
		out = []Rung{r}
	}
	return out
}

// even rounds down to an even number (at least 2).
func even(x float64) int {
	n := int(math.Floor(x/2)) * 2
	if n < 2 {
		n = 2
	}
	return n
}
