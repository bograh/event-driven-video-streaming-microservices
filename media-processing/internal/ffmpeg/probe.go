package ffmpeg

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"strconv"
)

var (
	// ErrInvalidInput: not a readable video (ADR-0094 INVALID_INPUT).
	ErrInvalidInput = errors.New("invalid input")
	// ErrUnsupportedFormat: a video stream this FFmpeg cannot decode (ADR-0094 UNSUPPORTED_FORMAT).
	ErrUnsupportedFormat = errors.New("unsupported format")
)

// Probe is what Media Processing needs to know about a source.
type Probe struct {
	DurationSeconds float64
	Width, Height   int // display size: swapped for ±90° rotation, as ffmpeg auto-rotates
	HasAudio        bool
	VideoCodec      string
}

type probeJSON struct {
	Streams []struct {
		CodecType   string            `json:"codec_type"`
		CodecName   string            `json:"codec_name"`
		Width       int               `json:"width"`
		Height      int               `json:"height"`
		Tags        map[string]string `json:"tags"`
		Disposition struct {
			AttachedPic int `json:"attached_pic"`
		} `json:"disposition"`
		SideDataList []struct {
			Rotation float64 `json:"rotation"`
		} `json:"side_data_list"`
	} `json:"streams"`
	Format struct {
		Duration string `json:"duration"`
	} `json:"format"`
}

// ProbeFile runs ffprobe. A file ffprobe cannot read is ErrInvalidInput.
func ProbeFile(ctx context.Context, path string) (Probe, error) {
	out, err := run(ctx, "ffprobe", "-v", "error", "-print_format", "json", "-show_format", "-show_streams", path)
	if err != nil {
		var exit *ExitError
		if errors.As(err, &exit) {
			return Probe{}, fmt.Errorf("%w: %s", ErrInvalidInput, exit.Stderr)
		}
		return Probe{}, err
	}
	return parseProbe(out)
}

func parseProbe(out []byte) (Probe, error) {
	var pj probeJSON
	if err := json.Unmarshal(out, &pj); err != nil {
		return Probe{}, fmt.Errorf("%w: unreadable ffprobe output", ErrInvalidInput)
	}
	var p Probe
	found := false
	for _, s := range pj.Streams {
		switch {
		case s.CodecType == "audio":
			p.HasAudio = true
		case s.CodecType == "video" && s.Disposition.AttachedPic == 0 && !found:
			found = true
			p.VideoCodec, p.Width, p.Height = s.CodecName, s.Width, s.Height
			rotation := 0.0
			if len(s.SideDataList) > 0 {
				rotation = s.SideDataList[0].Rotation
			} else if r, err := strconv.ParseFloat(s.Tags["rotate"], 64); err == nil {
				rotation = r
			}
			if math.Mod(math.Abs(rotation), 180) == 90 {
				p.Width, p.Height = p.Height, p.Width
			}
		}
	}
	if !found {
		return Probe{}, fmt.Errorf("%w: no video stream", ErrInvalidInput)
	}
	d, err := strconv.ParseFloat(pj.Format.Duration, 64)
	if err != nil || d <= 0 {
		return Probe{}, fmt.Errorf("%w: unknown duration", ErrInvalidInput)
	}
	p.DurationSeconds = d
	if p.VideoCodec == "" || p.VideoCodec == "unknown" || p.Width <= 0 || p.Height <= 0 {
		return Probe{}, fmt.Errorf("%w: video codec %q at %dx%d", ErrUnsupportedFormat, p.VideoCodec, p.Width, p.Height)
	}
	return p, nil
}
