package ffmpeg

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/bograh/event-driven-video-streaming-microservices/media-processing/internal/testenv"
	"github.com/stretchr/testify/require"
)

func TestParseProbe(t *testing.T) {
	p, err := parseProbe([]byte(`{"streams":[
		{"codec_type":"video","codec_name":"h264","width":1920,"height":1080},
		{"codec_type":"audio","codec_name":"aac"}],"format":{"duration":"12.500000"}}`))
	require.NoError(t, err)
	require.Equal(t, Probe{DurationSeconds: 12.5, Width: 1920, Height: 1080, HasAudio: true, VideoCodec: "h264"}, p)
}

func TestParseProbeSwapsRotatedDimensions(t *testing.T) {
	p, err := parseProbe([]byte(`{"streams":[{"codec_type":"video","codec_name":"h264","width":1920,"height":1080,
		"side_data_list":[{"rotation":-90}]}],"format":{"duration":"3"}}`))
	require.NoError(t, err)
	require.Equal(t, 1080, p.Width)
	require.Equal(t, 1920, p.Height)
}

func TestParseProbeSkipsCoverArt(t *testing.T) {
	_, err := parseProbe([]byte(`{"streams":[{"codec_type":"video","codec_name":"mjpeg","width":500,"height":500,
		"disposition":{"attached_pic":1}},{"codec_type":"audio","codec_name":"mp3"}],"format":{"duration":"200"}}`))
	require.ErrorIs(t, err, ErrInvalidInput)
}

func TestParseProbeClassifiesBadInput(t *testing.T) {
	for name, tc := range map[string]struct {
		json string
		want error
	}{
		"no video":        {`{"streams":[{"codec_type":"audio","codec_name":"aac"}],"format":{"duration":"3"}}`, ErrInvalidInput},
		"no duration":     {`{"streams":[{"codec_type":"video","codec_name":"h264","width":2,"height":2}],"format":{}}`, ErrInvalidInput},
		"unknown codec":   {`{"streams":[{"codec_type":"video","codec_name":"unknown","width":2,"height":2}],"format":{"duration":"3"}}`, ErrUnsupportedFormat},
		"zero size":       {`{"streams":[{"codec_type":"video","codec_name":"h264","width":0,"height":0}],"format":{"duration":"3"}}`, ErrUnsupportedFormat},
		"not json at all": {`garbage`, ErrInvalidInput},
	} {
		_, err := parseProbe([]byte(tc.json))
		require.ErrorIs(t, err, tc.want, name)
	}
}

func TestProbeFileReadsARealVideo(t *testing.T) {
	src := testenv.MakeVideo(t, t.TempDir(), testenv.VideoSpec{Seconds: 2, Width: 640, Height: 360, Audio: true})

	p, err := ProbeFile(context.Background(), src)

	require.NoError(t, err)
	require.Equal(t, 640, p.Width)
	require.Equal(t, 360, p.Height)
	require.True(t, p.HasAudio)
	require.Equal(t, "h264", p.VideoCodec)
	require.InDelta(t, 2.0, p.DurationSeconds, 0.2)
}

func TestProbeFileRejectsANonVideo(t *testing.T) {
	testenv.RequireFFmpeg(t)
	path := filepath.Join(t.TempDir(), "notes.txt")
	require.NoError(t, os.WriteFile(path, []byte("definitely not a video"), 0o644))

	_, err := ProbeFile(context.Background(), path)

	require.ErrorIs(t, err, ErrInvalidInput)
}

func TestRunWithAMissingBinaryIsNotAnExitError(t *testing.T) {
	_, err := run(context.Background(), "definitely-not-a-binary-xyz")
	require.Error(t, err)
	var exit *ExitError
	require.False(t, errors.As(err, &exit))
}
