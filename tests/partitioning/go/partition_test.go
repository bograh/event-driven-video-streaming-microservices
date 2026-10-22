package partitioning

import (
	"bufio"
	"os"
	"strconv"
	"strings"
	"testing"

	"github.com/twmb/franz-go/pkg/kgo"
)

// The Go plumbing library must configure producers with this partitioner so that
// keyed records land on the same partition as Java producers (ADR-0033, ADR-0037).
func TestStickyKeyPartitionerMatchesGolden(t *testing.T) {
	f, err := os.Open("../golden.tsv")
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()

	p := kgo.StickyKeyPartitioner(nil).ForTopic("any")
	rows := 0
	sc := bufio.NewScanner(f)
	for sc.Scan() {
		line := sc.Text()
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		parts := strings.Split(line, "\t")
		n, _ := strconv.Atoi(parts[1])
		want, _ := strconv.Atoi(parts[2])
		got := p.Partition(&kgo.Record{Key: []byte(parts[0])}, n)
		if got != want {
			t.Errorf("key %q partitions %d: got %d want %d", parts[0], n, got, want)
		}
		rows++
	}
	if rows != 24 {
		t.Fatalf("expected 24 golden rows, read %d", rows)
	}
}
