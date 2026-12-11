//go:build integration

package tripcommands

import (
	"context"
	"testing"

	"github.com/google/uuid"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
)

func testEndOffsets(t *testing.T, ctx context.Context, admin *kadm.Client, topic string) kadm.ListedOffsets {
	t.Helper()
	offsets, err := admin.ListEndOffsets(ctx, topic)
	if err != nil {
		t.Fatal(err)
	}
	if err := offsets.Error(); err != nil {
		t.Fatal(err)
	}
	if len(offsets[topic]) == 0 {
		t.Fatalf("в топике %s нет партиций", topic)
	}
	return offsets
}

func testGroupAtEnd(t *testing.T, ctx context.Context, client *kgo.Client, topic string) string {
	t.Helper()
	group := "tripgo-test-" + uuid.NewString()
	admin := kadm.NewClient(client)
	offsets := testEndOffsets(t, ctx, admin, topic)
	committed, err := admin.CommitOffsets(ctx, group, offsets.Offsets())
	if err != nil {
		t.Fatal(err)
	}
	if err := committed.Error(); err != nil {
		t.Fatal(err)
	}
	return group
}

func readNewTestRecords(t *testing.T, ctx context.Context, client *kgo.Client, topic string) {
	t.Helper()
	offsets := testEndOffsets(t, ctx, kadm.NewClient(client), topic)
	partitions := make(map[int32]kgo.Offset, len(offsets[topic]))
	for id, offset := range offsets[topic] {
		partitions[id] = kgo.NewOffset().At(offset.Offset)
	}
	client.AddConsumePartitions(map[string]map[int32]kgo.Offset{topic: partitions})
}
