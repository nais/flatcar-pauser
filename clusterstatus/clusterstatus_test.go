package clusterstatus

import (
	"context"
	"testing"
	"time"
)

func TestProducingMessage(t *testing.T) {
	client, err := New()
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	data := Data{
		OldestVersion: "1.2.3",
		NodesReady:    false,
		CanaryRunning: boolPtr(true),
		CephHealty:    boolPtr(false),
		InternalErr:   false,
		LastRun:       time.Time{},
	}
	err = client.SendStatus(ctx, data)
	if err != nil {
		t.Error(err)
	}
}

func boolPtr(b bool) *bool {
	return &b
}