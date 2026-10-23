package mediaprocessingv1_test

import (
	"testing"

	"google.golang.org/protobuf/proto"

	commonv1 "github.com/bograh/event-driven-video-streaming-microservices/contracts/go/streaming/common/v1"
	mediaprocessingv1 "github.com/bograh/event-driven-video-streaming-microservices/contracts/go/streaming/mediaprocessing/v1"
)

func TestTranscodingFailedRoundTrip(t *testing.T) {
	in := &mediaprocessingv1.TranscodingFailed{VideoId: "v-1", VideoVersion: 2,
		Reason: commonv1.FailureReason_FAILURE_REASON_ATTEMPTS_EXHAUSTED, Detail: "timeout", Attempts: 3}
	b, err := proto.Marshal(in)
	if err != nil {
		t.Fatal(err)
	}
	out := &mediaprocessingv1.TranscodingFailed{}
	if err := proto.Unmarshal(b, out); err != nil {
		t.Fatal(err)
	}
	if !proto.Equal(in, out) {
		t.Fatalf("round trip mismatch: got %v want %v", out, in)
	}
}
