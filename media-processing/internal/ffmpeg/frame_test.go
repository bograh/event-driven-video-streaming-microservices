package ffmpeg

import (
	"context"
	"image/png"
	"os"
	"path/filepath"
	"testing"

	"github.com/bograh/event-driven-video-streaming-microservices/media-processing/internal/testenv"
	"github.com/stretchr/testify/require"
)

func TestPosterTime(t *testing.T) {
	require.Equal(t, 0.0, PosterTime(0.5))
	require.Equal(t, 1.0, PosterTime(5))
	require.Equal(t, 6.0, PosterTime(60))
	require.Less(t, PosterTime(1.0), 1.0)
	require.Less(t, PosterTime(1.02), 1.02)
	require.GreaterOrEqual(t, PosterTime(1.02), 0.0)
}

func size(t *testing.T, path string) (int, int) {
	t.Helper()
	f, err := os.Open(path)
	require.NoError(t, err)
	defer f.Close()
	img, err := png.Decode(f)
	require.NoError(t, err)
	return img.Bounds().Dx(), img.Bounds().Dy()
}

func TestExtractFrameScalesDownToMaxWidth(t *testing.T) {
	dir := t.TempDir()
	src := testenv.MakeVideo(t, dir, testenv.VideoSpec{Seconds: 3, Width: 1920, Height: 1080})
	dst := filepath.Join(dir, "frame.png")

	require.NoError(t, ExtractFrame(context.Background(), src, dst, 1, 1280))

	w, h := size(t, dst)
	require.Equal(t, 1280, w)
	require.Equal(t, 720, h)
}

func TestExtractFrameNeverUpscales(t *testing.T) {
	dir := t.TempDir()
	src := testenv.MakeVideo(t, dir, testenv.VideoSpec{Seconds: 2, Width: 640, Height: 360})
	dst := filepath.Join(dir, "frame.png")

	require.NoError(t, ExtractFrame(context.Background(), src, dst, 0, 1280))

	w, h := size(t, dst)
	require.Equal(t, 640, w)
	require.Equal(t, 360, h)
}
