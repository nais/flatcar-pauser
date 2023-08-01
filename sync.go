package pauser

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/nais/flatcar-pauser/clusterstatus"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/common/model"
	"github.com/sirupsen/logrus"
	v1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes"
)

const (
	namespace         = "flatcar_pauser"
	JSONPATCH_REPLACE = "replace"
	JSONPATCH_ADD     = "add"
)

type Checks struct {
	DisableCanary    bool   `yaml:"disableCanary"`
	DisableCeph      bool   `yaml:"disableCeph"`
	DependsOnCluster string `yaml:"dependsOnCluster"`
}

type Syncer struct {
	checksConfig  Checks
	client        kubernetes.Interface
	promClient    PromClient
	log           *logrus.Entry
	clusterStatus clusterstatus.Informer

	cluster        string
	oldestVersion  string
	nodesReady     bool
	canaryRunning  bool
	cephHealty     bool
	internalErr    bool
	nodesUpgrading bool
	lastRun        time.Time

	canaryRunningGauge       prometheus.Gauge
	cephHealthyGauge         prometheus.Gauge
	nodesReadyGauge          *prometheus.GaugeVec
	nodesUpgradingGauge      prometheus.Gauge
	dependsOnReadyGauge      *prometheus.GaugeVec
	internalErrorGauge       prometheus.Gauge
	lastReceivedMessageGauge *prometheus.GaugeVec
}

func New(log *logrus.Entry, client kubernetes.Interface, promClient PromClient, clusterStatus clusterstatus.Informer, checks Checks) *Syncer {
	return &Syncer{
		client:        client,
		promClient:    promClient,
		log:           log,
		cluster:       os.Getenv("NAIS_CLUSTER_NAME"),
		clusterStatus: clusterStatus,
		checksConfig:  checks,
		nodesUpgradingGauge: prometheus.NewGauge(prometheus.GaugeOpts{
			Name:      "nodes_upgrading",
			Namespace: namespace,
			Help:      "are nodes upgrading",
		}),
		canaryRunningGauge: prometheus.NewGauge(prometheus.GaugeOpts{
			Name:      "canary_running",
			Namespace: namespace,
			Help:      "deploy canary status",
		}),
		cephHealthyGauge: prometheus.NewGauge(prometheus.GaugeOpts{
			Name:      "ceph_healthy",
			Namespace: namespace,
			Help:      "ceph health status",
		}),
		nodesReadyGauge: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Name:      "nodes_ready",
			Namespace: namespace,
			Help:      "all nodes ready",
		},
			[]string{"oldest_version"}),
		dependsOnReadyGauge: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Name:      "depends_on_ready",
			Namespace: namespace,
			Help:      "is depends-on cluster ready",
		},
			[]string{"depends_on", "oldest_version"}),
		internalErrorGauge: prometheus.NewGauge(prometheus.GaugeOpts{
			Name:      "internal_error",
			Namespace: namespace,
			Help:      "internal error in flatcar-updater",
		}),
		lastReceivedMessageGauge: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Name:      "last_received_message",
			Namespace: namespace,
			Help:      "last received kafka message",
		},
			[]string{"depends_on"}),
	}
}

func (s Syncer) Registry(registerer prometheus.Registerer) error {
	if err := registerer.Register(s.canaryRunningGauge); err != nil {
		return err
	}
	if err := registerer.Register(s.cephHealthyGauge); err != nil {
		return err
	}
	if err := registerer.Register(s.nodesReadyGauge); err != nil {
		return err
	}
	if err := registerer.Register(s.dependsOnReadyGauge); err != nil {
		return err
	}
	if err := registerer.Register(s.internalErrorGauge); err != nil {
		return err
	}
	if err := registerer.Register(s.lastReceivedMessageGauge); err != nil {
		return err
	}
	if err := registerer.Register(s.nodesUpgradingGauge); err != nil {
		return err
	}
	return nil
}

func (s *Syncer) Run(ctx context.Context) {
	ticker := time.NewTicker(3 * time.Minute)
	defer ticker.Stop()
	for {
		if err := s.run(ctx); err != nil {
			if !errors.Is(err, context.Canceled) {
				s.log.WithError(err).Error("sync problem")
			}
		}
		s.lastRun = time.Now()

		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

func (s *Syncer) publishStatus(ctx context.Context) error {
	var (
		canaryRunning *bool
		cephHealty    *bool
	)
	if !s.checksConfig.DisableCanary {
		canaryRunning = &s.canaryRunning
	}
	if !s.checksConfig.DisableCeph {
		cephHealty = &s.cephHealty
	}
	data := clusterstatus.Status{
		OldestVersion: s.oldestVersion,
		NodesReady:    s.nodesReady,
		CanaryRunning: canaryRunning,
		CephHealthy:   cephHealty,
		InternalErr:   s.internalErr,
		LastRun:       s.lastRun,
		Cluster:       s.cluster,
	}

	return s.clusterStatus.SendStatus(ctx, data)
}

var regImageVersion = regexp.MustCompile(`(\d+\.\d+\.\d+)`)

func (s *Syncer) run(ctx context.Context) error {
	s.log.Infof("running cluster checks")
	if err := s.checkCluster(ctx); err != nil {
		return err
	}

	s.log.Infof("publish status to kafka")
	if err := s.publishStatus(ctx); err != nil {
		return err
	}

	s.log.Infof("checks if dependsOnCluster[%s] is set", s.checksConfig.DependsOnCluster)
	if s.checksConfig.DependsOnCluster == "" {
		return nil
	}

	dependsOnVersion, err := s.checkDependsOn(ctx)
	s.log.Infof("depends-on-version is %s", dependsOnVersion)
	if err != nil {
		return err
	}

	s.log.Infof("fetching nodes")
	nodes, err := s.client.CoreV1().Nodes().List(ctx, metav1.ListOptions{
		Limit: 1000,
	})
	if err != nil {
		return err
	}

	paused := !isNewer(dependsOnVersion, s.oldestVersion)
	s.log.Infof("annotation should be set to %t", paused)
	for _, node := range nodes.Items {
		err := s.patchNode(ctx, node, paused)
		if err != nil {
			s.log.WithError(err).Errorf("patching node %s failed", node.Name)
		}
	}

	return nil
}

type JsonPatch struct {
	Op    string `json:"op"`
	Path  string `json:"path"`
	Value string `json:"value"`
}

func (s *Syncer) patchNode(ctx context.Context, node v1.Node, paused bool) error {
	const annotation = "flatcar-linux-update.v1.flatcar-linux.net/reboot-paused"
	rebootPaused, ok := node.Annotations[annotation]
	s.log.Infof("Node: %s, rebootPaused: %s, ok: %v", node.Name, rebootPaused, ok)
	if !ok {
		s.log.Infof("annotation not set. patching node %s with %t", node.Name, paused)
		patch := createPatch(JSONPATCH_ADD, annotation, paused)
		s.log.Infof("created patch: %v", patch)
		err := s.patch(ctx, node, patch)
		if err != nil {
			return err
		}
		if paused {
			rebootPaused = "true"
		} else {
			rebootPaused = "false"
		}
	}

	rebootPausedBool, err := strconv.ParseBool(rebootPaused)
	if err != nil {
		return err
	}

	if rebootPausedBool == paused {
		return nil
	}

	patch := createPatch(JSONPATCH_REPLACE, annotation, paused)

	err = s.patch(ctx, node, patch)
	if err != nil {
		return err
	}
	return nil
}

func (s *Syncer) patch(ctx context.Context, node v1.Node, patch []JsonPatch) error {
	patchBytes, err := json.Marshal(patch)
	if err != nil {
		return err
	}

	s.log.Infof("Patching node %s with paused %s", node.Name, patchBytes)
	_, err = s.client.CoreV1().Nodes().Patch(ctx, node.Name, types.JSONPatchType, patchBytes, metav1.PatchOptions{})
	return err
}

func (s *Syncer) checkDependsOn(ctx context.Context) (string, error) {
	data, ok := s.clusterStatus.ReceiveStatus()
	s.log.Infof("data: %v", data)
	if ok {
		s.lastReceivedMessageGauge.WithLabelValues(s.checksConfig.DependsOnCluster).SetToCurrentTime()
	}

	s.dependsOnReadyGauge.Reset()
	if !ok || !data.AllOK() {
		s.dependsOnReadyGauge.WithLabelValues(s.checksConfig.DependsOnCluster, data.OldestVersion).Set(0)
		return "", fmt.Errorf("depends on cluster not OK")
	}
	s.dependsOnReadyGauge.WithLabelValues(s.checksConfig.DependsOnCluster, data.OldestVersion).Set(1)
	return data.OldestVersion, nil
}

func (s *Syncer) checkCluster(ctx context.Context) error {
	checks := []func(context.Context) error{
		s.checkNodes,
		s.checkCanary,
		s.checkCeph,
	}

	errors := []error{}
	for _, f := range checks {
		if err := f(ctx); err != nil {
			errors = append(errors, err)
		}
	}

	if len(errors) > 0 {
		errmsg := []string{}
		for _, err := range errors {
			errmsg = append(errmsg, err.Error())
		}
		s.internalErr = true
		s.internalErrorGauge.Set(1)
		return fmt.Errorf("run error: %v", strings.Join(errmsg, ", "))
	}

	s.internalErr = false
	s.internalErrorGauge.Set(0)
	return nil
}

func (s *Syncer) checkNodes(ctx context.Context) error {
	nodes, err := s.client.CoreV1().Nodes().List(ctx, metav1.ListOptions{
		Limit: 1000,
	})
	if err != nil {
		return err
	}

	current := ""
	nodesReady := true
	nodesUpgrading := false

	for _, node := range nodes.Items {
		matches := regImageVersion.FindStringSubmatch(node.Status.NodeInfo.OSImage)
		if len(matches) == 0 {
			s.log.Warnf("unexpected os image: %q", node.Status.NodeInfo.OSImage)
			continue
		}

		// if !nodesReady {
		for _, con := range node.Status.Conditions {
			s.log.Infof("%v - %v: %v", node.Name, con.Type, con.Status)
			if con.Type == v1.NodeReady && (con.Status == v1.ConditionUnknown || con.Status != v1.ConditionTrue) {
				nodesReady = false
				break
			}
		}
		//}

		if node.Annotations["flatcar-linux-update.v1.flatcar-linux.net/reboot-paused"] == "false" && node.Annotations["flatcar-linux-update.v1.flatcar-linux.net/status"] == "UPDATE_STATUS_UPDATED_NEED_REBOOT" {
			nodesUpgrading = true
		}

		current = oldest(current, matches[0])
	}

	s.oldestVersion = current
	s.nodesReady = nodesReady
	s.nodesUpgrading = nodesUpgrading

	if s.nodesUpgrading {
		s.nodesUpgradingGauge.Set(1)
	} else {
		s.nodesUpgradingGauge.Set(0)
	}

	if nodesReady {
		s.nodesReadyGauge.WithLabelValues(current).Set(1)
	} else {
		s.nodesReadyGauge.WithLabelValues(current).Set(0)
	}

	return nil
}

func (s *Syncer) checkCanary(ctx context.Context) error {
	if s.checksConfig.DisableCanary {
		return nil
	}

	rs, err := s.client.AppsV1().ReplicaSets("nais-verification").List(ctx, metav1.ListOptions{
		LabelSelector: "app=nais-deploy-canary",
	})
	if err != nil {
		return err
	}

	running := false
	for _, r := range rs.Items {
		if r.Status.ReadyReplicas > 0 && r.CreationTimestamp.After(time.Now().Add(-6*time.Minute)) {
			running = true
			break
		}
	}

	s.canaryRunning = running
	if s.canaryRunning {
		s.canaryRunningGauge.Set(1)
	} else {
		s.canaryRunningGauge.Set(0)
	}
	return nil
}

func (s *Syncer) checkCeph(ctx context.Context) error {
	if s.checksConfig.DisableCeph {
		return nil
	}

	value, _, err := s.promClient.Query(ctx, "ceph_health_status", time.Now())
	if err != nil {
		return err
	}

	if value == nil {
		s.cephHealty = true
		return nil
	}

	val, ok := value.(model.Vector)
	if !ok {
		s.log.Errorf("Cast issue with prom metric from %T", value)
		s.cephHealty = false
		return nil
	}

	s.cephHealty = float64(val[0].Value) == 0
	if float64(val[0].Value) == 0 {
		s.cephHealthyGauge.Set(1)
	} else {
		s.cephHealthyGauge.Set(0)
	}

	return nil
}

func oldest(a, b string) string {
	if a == "" || a == b {
		return b
	}
	if b == "" {
		return a
	}

	if isNewer(a, b) {
		return b
	}
	return a
}

// isNewer return true if a is newer than b
func isNewer(a, b string) bool {
	aparts := strings.Split(a, ".")
	bparts := strings.Split(b, ".")

	for i, av := range aparts {
		bv := bparts[i]
		if av == bv {
			continue
		}

		ai, _ := strconv.Atoi(av)
		bi, _ := strconv.Atoi(bv)
		return ai > bi
	}

	return false
}

func createPatch(operation, annotation string, paused bool) []JsonPatch {
	patch := make([]JsonPatch, 1)

	patch[0].Op = operation
	patch[0].Path = fmt.Sprintf("/metadata/annotations/%s", strings.Replace(annotation, "/", "~1", -1))

	if paused {
		patch[0].Value = "true"
	} else {
		patch[0].Value = "false"
	}
	return patch
}
