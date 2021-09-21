//go:build integration
// +build integration

package clusterstatus

import (
	"context"
	"testing"
	"time"

	"github.com/sirupsen/logrus"
)

func TestProducingMessage(t *testing.T) {
	client, err := New([]string{"localhost:29092"}, nil, "aura.flatcar-pauser", "local", logrus.NewEntry(logrus.StandardLogger()))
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
		CanaryRunning: boolPtr(true),
		CephHealty:    boolPtr(false),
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

func boolPtr(b bool) *bool {
	return &b
}
