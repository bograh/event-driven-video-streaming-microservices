package ffmpeg

import (
	"context"
	"fmt"
	"math"
)

// PosterTime is when the poster frame is taken: 10 % of the duration, but no earlier than 1 s, or 0 s
// for sources shorter than 1 s (ADR-0099). It stays 0.1 s inside the clip so the seek never lands at
// or past the end.
func PosterTime(durationSeconds float64) float64 {
	if durationSeconds < 1 {
		return 0
	}
	return math.Max(0, math.Min(math.Max(1, durationSeconds*0.1), durationSeconds-0.1))
}

// ExtractFrame writes the frame at atSeconds to dstPNG, scaled to at most maxWidth wide with the aspect
// ratio kept and never upscaled (ADR-0099).
func ExtractFrame(ctx context.Context, src, dstPNG string, atSeconds float64, maxWidth int) error {
	_, err := run(ctx, "ffmpeg", "-nostdin", "-hide_banner", "-loglevel", "error", "-y",
		"-ss", fmt.Sprintf("%.3f", atSeconds), "-i", src, "-frames:v", "1",
		"-vf", fmt.Sprintf("scale='min(%d,iw)':-2", maxWidth), dstPNG)
	return err
}
