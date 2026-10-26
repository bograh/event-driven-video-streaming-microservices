// Package ffmpeg runs the FFmpeg CLI (ADR-0105): probing, HLS transcoding and frame extraction. Each
// process runs under exec.CommandContext, so cancelling its context kills it.
package ffmpeg

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os/exec"
	"strings"
	"time"
)

const stderrLimit = 4096

// ExitError is a failed process. Stderr holds the end of its error output, used as the failure
// detail (ADR-0094).
type ExitError struct {
	Program string
	Err     error
	Stderr  string
}

func (e *ExitError) Error() string { return fmt.Sprintf("%s: %v: %s", e.Program, e.Err, e.Stderr) }
func (e *ExitError) Unwrap() error { return e.Err }

// tail keeps only the last stderrLimit bytes written to it.
type tail struct{ buf []byte }

func (t *tail) Write(p []byte) (int, error) {
	t.buf = append(t.buf, p...)
	if len(t.buf) > stderrLimit {
		t.buf = t.buf[len(t.buf)-stderrLimit:]
	}
	return len(p), nil
}

// run executes program and returns its stdout. If ctx ended, the error wraps context.Cause(ctx)
// rather than the kill signal, so callers can tell a timeout or a cancellation from a failure.
func run(ctx context.Context, program string, args ...string) ([]byte, error) {
	cmd := exec.CommandContext(ctx, program, args...)
	cmd.WaitDelay = 5 * time.Second
	var stdout bytes.Buffer
	var stderr tail
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		if ctx.Err() != nil {
			return nil, fmt.Errorf("%s: %w", program, context.Cause(ctx))
		}
		detail := strings.TrimSpace(string(stderr.buf))
		// Only a normal non-zero exit says the input is bad. A missing binary or a process killed by a
		// signal (for example the OOM killer) is transient and must not be taken for an input fault.
		var exit *exec.ExitError
		if errors.As(err, &exit) && exit.ProcessState.Exited() {
			return nil, &ExitError{Program: program, Err: err, Stderr: detail}
		}
		return nil, fmt.Errorf("%s: %w: %s", program, err, detail)
	}
	return stdout.Bytes(), nil
}
