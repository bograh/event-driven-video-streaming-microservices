package platformv1_test

import (
	"testing"

	"google.golang.org/protobuf/proto"

	platformv1 "github.com/bograh/event-driven-video-streaming-microservices/contracts/go/streaming/platform/v1"
)

func TestProbeRoundTrip(t *testing.T) {
	in := &platformv1.Probe{ProbeId: "p-1", Note: "hello"}

	b, err := proto.Marshal(in)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	out := &platformv1.Probe{}
	if err := proto.Unmarshal(b, out); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if !proto.Equal(in, out) {
		t.Fatalf("round trip mismatch: got %v want %v", out, in)
	}
}
