package pauser

import (
	"context"
	"testing"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/sirupsen/logrus"
	appsv1 "k8s.io/api/apps/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes/fake"
)

func probeDaemonSet(desired, ready, updated int32) *appsv1.DaemonSet {
	return &appsv1.DaemonSet{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "probe",
			Namespace: "test",
			Labels:    map[string]string{"app.kubernetes.io/component": "probe"},
		},
		Status: appsv1.DaemonSetStatus{
			DesiredNumberScheduled: desired,
			NumberReady:            ready,
			UpdatedNumberScheduled: updated,
		},
	}
}

func TestCheckWorkloads(t *testing.T) {
	tests := []struct {
		name  string
		ds    *appsv1.DaemonSet
		ready bool
	}{
		{name: "no daemonset", ds: nil, ready: false},
		{name: "ready on all nodes", ds: probeDaemonSet(3, 3, 3), ready: true},
		{name: "not ready on all nodes", ds: probeDaemonSet(3, 2, 3), ready: false},
		{name: "old revision still rolling", ds: probeDaemonSet(3, 3, 2), ready: false},
		{name: "schedules nowhere", ds: probeDaemonSet(0, 0, 0), ready: false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			client := fake.NewSimpleClientset()
			if tt.ds != nil {
				client = fake.NewSimpleClientset(tt.ds)
			}
			s := &Syncer{
				client:    client,
				namespace: "test",
				log:       logrus.NewEntry(logrus.StandardLogger()),
				workloadsReadyGauge: prometheus.NewGauge(prometheus.GaugeOpts{
					Name:      "workloads_ready",
					Namespace: namespace,
				}),
			}

			if err := s.checkWorkloads(context.Background()); err != nil {
				t.Fatal(err)
			}
			if s.workloadsReady != tt.ready {
				t.Errorf("workloadsReady = %t, want %t", s.workloadsReady, tt.ready)
			}
		})
	}
}
