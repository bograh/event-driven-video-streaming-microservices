package producer

import (
	"context"
	"testing"

	"github.com/bograh/event-driven-video-streaming-microservices/libs/go/messaging/internal/testkit"
	"github.com/stretchr/testify/require"
	"github.com/twmb/franz-go/pkg/kgo"
)

func TestMain(m *testing.M) { testkit.Main(m) }

func TestOptionsProduceWithAcksAllAndMurmur2Keys(t *testing.T) {
	ctx := context.Background()
	topic := testkit.Topic(t, "producer")
	cl := testkit.Client(t, Options(DefaultConfig())...)

	for _, key := range []string{"video-1", "video-2", "video-3", "video-4"} {
		r := &kgo.Record{Topic: topic, Key: []byte(key), Value: []byte("v")}
		require.NoError(t, cl.ProduceSync(ctx, r).FirstErr())
		want := kgo.StickyKeyPartitioner(nil).ForTopic(topic).Partition(r, 3)
		require.Equal(t, int32(want), r.Partition, key)
	}
	require.Equal(t, kgo.AllISRAcks(), cl.OptValue(kgo.RequiredAcks))
}
