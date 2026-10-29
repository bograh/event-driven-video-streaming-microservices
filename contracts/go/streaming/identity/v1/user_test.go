package identityv1_test

import (
	"testing"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	identityv1 "github.com/bograh/event-driven-video-streaming-microservices/contracts/go/streaming/identity/v1"
)

func TestUserDeletedRoundTrip(t *testing.T) {
	in := &identityv1.UserDeleted{User: &identityv1.User{
		UserId: "u-1", Email: "ada@example.com", DisplayName: "Ada", Roles: []string{"user"}, Version: 4,
		CreatedAt: timestamppb.Now(), UpdatedAt: timestamppb.Now(),
	}}
	b, err := proto.Marshal(in)
	if err != nil {
		t.Fatal(err)
	}
	out := &identityv1.UserDeleted{}
	if err := proto.Unmarshal(b, out); err != nil {
		t.Fatal(err)
	}
	if !proto.Equal(in, out) {
		t.Fatalf("round trip mismatch: got %v want %v", out, in)
	}
	if string(out.ProtoReflect().Descriptor().FullName()) != "streaming.identity.v1.UserDeleted" {
		t.Fatalf("unexpected full name %s", out.ProtoReflect().Descriptor().FullName())
	}
}
