package pauser

import (
	"github.com/prometheus/client_golang/prometheus"
)

const (
	namespace = "flatcar_updater"
)

var (
	CanaryRunningGauge = prometheus.NewGauge(prometheus.GaugeOpts{
		Name:      "canary_running",
		Namespace: namespace,
		Help:      "deploy canary status",
	})

	CephHealthyGague = prometheus.NewGauge(prometheus.GaugeOpts{
		Name:      "ceph_healthy",
		Namespace: namespace,
		Help: "ceph health status",
	})
)