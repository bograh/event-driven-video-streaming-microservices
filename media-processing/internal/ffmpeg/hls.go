package ffmpeg

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
)

// TranscodeHLS encodes src into an HLS ladder with fMP4 segments (ADR-0045, ADR-0098):
// outDir/master.m3u8 and, per rung, outDir/{name}/index.m3u8 with its init and media segments.
// Segments are 6 s; keyframes are forced every 2 s with scene-cut keyframes off, so boundaries line up
// across renditions.
func TranscodeHLS(ctx context.Context, src, outDir string, p Probe, rungs []Rung) error {
	if err := os.MkdirAll(outDir, 0o755); err != nil {
		return err
	}
	for _, r := range rungs {
		if err := os.MkdirAll(filepath.Join(outDir, r.Name), 0o755); err != nil {
			return err
		}
	}
	args := []string{"-nostdin", "-hide_banner", "-loglevel", "error", "-y", "-i", src,
		"-filter_complex", scaleGraph(rungs)}
	streams := make([]string, 0, len(rungs))
	for i, r := range rungs {
		n := strconv.Itoa(i)
		args = append(args, "-map", "[v"+n+"]",
			"-c:v:"+n, "libx264", "-profile:v:"+n, "high",
			"-b:v:"+n, strconv.Itoa(r.VideoBitrate),
			"-maxrate:v:"+n, strconv.Itoa(r.MaxRate),
			"-bufsize:v:"+n, strconv.Itoa(2*r.MaxRate))
		entry := "v:" + n
		if p.HasAudio {
			args = append(args, "-map", "0:a:0")
			entry += ",a:" + n
		}
		streams = append(streams, entry+",name:"+r.Name)
	}
	if p.HasAudio {
		args = append(args, "-c:a", "aac", "-b:a", strconv.Itoa(AudioBitrate), "-ac", "2", "-ar", "48000")
	}
	args = append(args,
		"-preset", "veryfast", "-pix_fmt", "yuv420p",
		"-sc_threshold", "0", "-force_key_frames", "expr:gte(t,n_forced*2)",
		"-f", "hls", "-hls_time", "6", "-hls_playlist_type", "vod",
		"-hls_segment_type", "fmp4", "-hls_flags", "independent_segments",
		"-hls_fmp4_init_filename", "init.mp4",
		"-hls_segment_filename", filepath.Join(outDir, "%v", "seg_%05d.m4s"),
		"-master_pl_name", "master.m3u8",
		"-var_stream_map", strings.Join(streams, " "),
		filepath.Join(outDir, "%v", "index.m3u8"))
	_, err := run(ctx, "ffmpeg", args...)
	return err
}

// scaleGraph splits the video into one scaled output per rung: [v0], [v1], …
func scaleGraph(rungs []Rung) string {
	if len(rungs) == 1 {
		return fmt.Sprintf("[0:v]scale=%d:%d[v0]", rungs[0].Width, rungs[0].Height)
	}
	var b strings.Builder
	fmt.Fprintf(&b, "[0:v]split=%d", len(rungs))
	for i := range rungs {
		fmt.Fprintf(&b, "[s%d]", i)
	}
	for i, r := range rungs {
		fmt.Fprintf(&b, ";[s%d]scale=%d:%d[v%d]", i, r.Width, r.Height, i)
	}
	return b.String()
}
