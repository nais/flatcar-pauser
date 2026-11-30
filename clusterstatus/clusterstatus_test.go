//go:build integration

package clusterstatus

import (
	"context"
	"io"
	"log/slog"
	"testing"
	"time"
)

func TestProducingMessage(t *testing.T) {
	log := slog.New(slog.NewJSONHandler(io.Discard, nil))
	client, err := New([]string{"localhost:29092"}, nil, "nais.flatcar-pauser", "local", log)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())

	if err := client.Start(ctx); err != nil {
		t.Error(err)
	}

	data := Status{
		Cluster:       "local",
		OldestVersion: "1.2.3",
		NodesReady:    false,
		InternalErr:   false,
		LastRun:       time.Now(),
	}
	err = client.SendStatus(ctx, data)
	if err != nil {
		t.Error(err)
	}

	time.Sleep(100 * time.Millisecond)
	cancel()
}
