// Command transcoder turns each uploaded video into an HLS ladder (spec §5.3).
package main

import (
	"context"
	"log/slog"
	"os"
	"os/signal"
	"syscall"

	"github.com/bograh/event-driven-video-streaming-microservices/media-processing/internal/app"
	"github.com/bograh/event-driven-video-streaming-microservices/media-processing/internal/config"
	"github.com/bograh/event-driven-video-streaming-microservices/media-processing/internal/transcode"
)

func main() {
	log := slog.New(slog.NewJSONHandler(os.Stdout, nil)).With("service", "transcoder")
	cfg, err := config.Load(os.Getenv)
	if err != nil {
		log.Error("invalid configuration", "err", err)
		os.Exit(2)
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := app.Run(ctx, cfg, transcode.Deployable(), log); err != nil {
		log.Error("transcoder failed", "err", err)
		os.Exit(1)
	}
}
