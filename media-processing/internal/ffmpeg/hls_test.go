package ffmpeg

import (
	"bufio"
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/bograh/event-driven-video-streaming-microservices/media-processing/internal/testenv"
	"github.com/stretchr/testify/require"
)

// uris returns the non-comment lines of a playlist and the URI of its EXT-X-MAP, if any.
func uris(t *testing.T, path string) (lines []string, mapURI string) {
	t.Helper()
	f, err := os.Open(path)
	require.NoError(t, err)
	defer f.Close()
	sc := bufio.NewScanner(f)
	for sc.Scan() {
		l := strings.TrimSpace(sc.Text())
		switch {
		case strings.HasPrefix(l, "#EXT-X-MAP:"):
			_, rest, _ := strings.Cut(l, `URI="`)
			mapURI, _, _ = strings.Cut(rest, `"`)
		case l != "" && !strings.HasPrefix(l, "#"):
			lines = append(lines, l)
		}
	}
	return lines, mapURI
}

func transcode(t *testing.T, v testenv.VideoSpec) (string, Probe, []Rung) {
	t.Helper()
	dir := t.TempDir()
	src := testenv.MakeVideo(t, dir, v)
	p, err := ProbeFile(context.Background(), src)
	require.NoError(t, err)
	rungs := Ladder(p)
	out := filepath.Join(dir, "hls")
	require.NoError(t, TranscodeHLS(context.Background(), src, out, p, rungs))
	return out, p, rungs
}

func TestTranscodeHLSWritesAMasterAndOneFMP4PlaylistPerRendition(t *testing.T) {
	out, _, rungs := transcode(t, testenv.VideoSpec{Seconds: 13, Width: 1280, Height: 720, Audio: true})
	require.Len(t, rungs, 2)

	master, err := os.ReadFile(filepath.Join(out, "master.m3u8"))
	require.NoError(t, err)
	require.Equal(t, 2, strings.Count(string(master), "#EXT-X-STREAM-INF"))
	require.Contains(t, string(master), "RESOLUTION=640x360")
	require.Contains(t, string(master), "RESOLUTION=1280x720")
	require.Contains(t, string(master), "mp4a")

	variants, _ := uris(t, filepath.Join(out, "master.m3u8"))
	require.ElementsMatch(t, []string{"360p/index.m3u8", "720p/index.m3u8"}, variants)
	for _, v := range variants {
		playlist := filepath.Join(out, v)
		body, err := os.ReadFile(playlist)
		require.NoError(t, err)
		require.Contains(t, string(body), "#EXT-X-PLAYLIST-TYPE:VOD")
		segments, mapURI := uris(t, playlist)
		require.NotEmpty(t, mapURI, "fMP4 needs an init segment")
		require.GreaterOrEqual(t, len(segments), 2, v)
		for _, s := range append(segments, mapURI) {
			require.False(t, filepath.IsAbs(s) || strings.Contains(s, "://"), "relative URI expected: %s", s)
			require.FileExists(t, filepath.Join(filepath.Dir(playlist), s))
		}
	}
}

func TestASmallSilentSourceGetsOneVideoOnlyRendition(t *testing.T) {
	out, _, rungs := transcode(t, testenv.VideoSpec{Seconds: 3, Width: 320, Height: 240})

	require.Equal(t, "240p", rungs[0].Name)
	master, err := os.ReadFile(filepath.Join(out, "master.m3u8"))
	require.NoError(t, err)
	require.Equal(t, 1, strings.Count(string(master), "#EXT-X-STREAM-INF"))
	require.NotContains(t, string(master), "mp4a")
	require.FileExists(t, filepath.Join(out, "240p", "index.m3u8"))
}

func TestTranscodeHLSStopsWhenTheContextEnds(t *testing.T) {
	dir := t.TempDir()
	src := testenv.MakeVideo(t, dir, testenv.VideoSpec{Seconds: 20, Width: 1920, Height: 1080})
	p, err := ProbeFile(context.Background(), src)
	require.NoError(t, err)
	ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
	defer cancel()

	err = TranscodeHLS(ctx, src, filepath.Join(dir, "hls"), p, Ladder(p))

	require.ErrorIs(t, err, context.DeadlineExceeded)
	var exit *ExitError
	require.NotErrorAs(t, err, &exit)
}
