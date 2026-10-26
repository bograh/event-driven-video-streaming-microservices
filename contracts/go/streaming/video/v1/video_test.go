package videov1_test

import (
	"testing"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	commonv1 "github.com/bograh/event-driven-video-streaming-microservices/contracts/go/streaming/common/v1"
	videov1 "github.com/bograh/event-driven-video-streaming-microservices/contracts/go/streaming/video/v1"
)

func TestVideoReadyRoundTrip(t *testing.T) {
	in := &videov1.VideoReady{Video: &videov1.Video{
		VideoId: "v-1", OwnerId: "u-1", Title: "t", Status: videov1.VideoStatus_VIDEO_STATUS_READY, Version: 3,
		CreatedAt: timestamppb.Now(), ThumbnailKey: proto.String("v-1/thumbnails/poster.jpg"),
		MasterPlaylistKey: proto.String("v-1/hls/master.m3u8"),
		Renditions:        []*commonv1.Rendition{{Name: "720p", Width: 1280, Height: 720, BandwidthBps: 2996000}},
		DurationSeconds:   10,
	}}
	b, err := proto.Marshal(in)
	if err != nil {
		t.Fatal(err)
	}
	out := &videov1.VideoReady{}
	if err := proto.Unmarshal(b, out); err != nil {
		t.Fatal(err)
	}
	if !proto.Equal(in, out) {
		t.Fatalf("round trip mismatch: got %v want %v", out, in)
	}
	if string(out.ProtoReflect().Descriptor().FullName()) != "streaming.video.v1.VideoReady" {
		t.Fatalf("unexpected full name %s", out.ProtoReflect().Descriptor().FullName())
	}
}

func TestUnsetThumbnailIsAbsent(t *testing.T) {
	v := &videov1.Video{VideoId: "v-1"}
	if v.ThumbnailKey != nil {
		t.Fatal("thumbnail_key must be optional (presence tracked)")
	}
}
