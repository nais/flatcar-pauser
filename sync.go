package pauser

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/nais/flatcar-pauser/clusterstatus"
	"github.com/prometheus/client_golang/prometheus"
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
	DependsOnCluster string `yaml:"dependsOnCluster"`
}

type Syncer struct {
	checksConfig  Checks
	client        kubernetes.Interface
	promClient    PromClient
	log           *slog.Logger
	clusterStatus clusterstatus.Informer

	cluster        string
	namespace      string
	oldestVersion  string
	nodesReady     bool
	workloadsReady bool
	internalErr    bool
	nodesUpgrading bool
	lastRun        time.Time

	nodesReadyGauge          *prometheus.GaugeVec
	workloadsReadyGauge      prometheus.Gauge
	nodesUpgradingGauge      prometheus.Gauge
	dependsOnReadyGauge      *prometheus.GaugeVec
	internalErrorGauge       prometheus.Gauge
	lastReceivedMessageGauge *prometheus.GaugeVec
}

func New(log *slog.Logger, client kubernetes.Interface, promClient PromClient, clusterStatus clusterstatus.Informer, checks Checks) *Syncer {
	return &Syncer{
		client:        client,
		promClient:    promClient,
		log:           log,
		cluster:       os.Getenv("NAIS_CLUSTER_NAME"),
		namespace:     ownNamespace(),
		clusterStatus: clusterStatus,
		checksConfig:  checks,
		workloadsReadyGauge: prometheus.NewGauge(prometheus.GaugeOpts{
			Name:      "workloads_ready",
			Namespace: namespace,
			Help:      "probe daemonset ready on all nodes",
		}),
		nodesUpgradingGauge: prometheus.NewGauge(prometheus.GaugeOpts{
			Name:      "nodes_upgrading",
			Namespace: namespace,
			Help:      "are nodes upgrading",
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
	if err := registerer.Register(s.nodesReadyGauge); err != nil {
		return err
	}
	if err := registerer.Register(s.workloadsReadyGauge); err != nil {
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
				s.log.Error("sync problem", "error", err)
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
	data := clusterstatus.Status{
		OldestVersion:  s.oldestVersion,
		NodesReady:     s.nodesReady,
		WorkloadsReady: s.workloadsReady,
		InternalErr:    s.internalErr,
		LastRun:        s.lastRun,
		Cluster:        s.cluster,
	}

	return s.clusterStatus.SendStatus(ctx, data)
}

var regImageVersion = regexp.MustCompile(`(\d+\.\d+\.\d+)`)

func (s *Syncer) run(ctx context.Context) error {
	s.log.Info("running cluster checks")
	if err := s.checkCluster(ctx); err != nil {
		return err
	}

	s.log.Info("publish status to kafka")
	if err := s.publishStatus(ctx); err != nil {
		return err
	}

	s.log.Info("checks if dependsOnCluster is set", "dependsOnCluster", s.checksConfig.DependsOnCluster)
	if s.checksConfig.DependsOnCluster == "" {
		return nil
	}

	dependsOnVersion, err := s.checkDependsOn(ctx)
	s.log.Info("depends-on-version", "version", dependsOnVersion)
	if err != nil {
		return err
	}

	s.log.Info("fetching nodes")
	nodes, err := s.client.CoreV1().Nodes().List(ctx, metav1.ListOptions{
		Limit: 1000,
	})
	if err != nil {
		return err
	}

	paused := !isNewer(dependsOnVersion, s.oldestVersion)
	s.log.Info("setting annotation", "paused", paused)
	for _, node := range nodes.Items {
		err := s.patchNode(ctx, node, paused)
		if err != nil {
			s.log.Error("patching node failed", "node", node.Name, "error", err)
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
	s.log.Info("node annotation", "node", node.Name, "rebootPaused", rebootPaused, "ok", ok)
	if !ok {
		s.log.Info("annotation not set, patching node", "node", node.Name, "paused", paused)
		patch := createPatch(JSONPATCH_ADD, annotation, paused)
		s.log.Info("created patch", slog.Any("patch", patch))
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

	s.log.Info("patching node", "node", node.Name, "patch", string(patchBytes))
	_, err = s.client.CoreV1().Nodes().Patch(ctx, node.Name, types.JSONPatchType, patchBytes, metav1.PatchOptions{})
	return err
}

func (s *Syncer) checkDependsOn(ctx context.Context) (string, error) {
	data, ok := s.clusterStatus.ReceiveStatus()
	s.log.Info("depends-on status", slog.Any("status", data))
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
		s.checkWorkloads,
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
			s.log.Warn("unexpected os image", "osImage", node.Status.NodeInfo.OSImage)
			continue
		}

		// if !nodesReady {
		for _, con := range node.Status.Conditions {
			s.log.Info("node condition", "node", node.Name, "type", string(con.Type), "status", string(con.Status))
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

// checkWorkloads verifies that the probe daemonset is ready on every node it
// schedules on, including running the latest revision. After a node reboot its
// probe pod must become ready again, which makes this a per-node post-upgrade
// smoke test.
func (s *Syncer) checkWorkloads(ctx context.Context) error {
	dss, err := s.client.AppsV1().DaemonSets(s.namespace).List(ctx, metav1.ListOptions{
		LabelSelector: "app.kubernetes.io/component=probe",
	})
	if err != nil {
		return err
	}

	ready := false
	for _, ds := range dss.Items {
		status := ds.Status
		if status.DesiredNumberScheduled > 0 &&
			status.DesiredNumberScheduled == status.NumberReady &&
			status.DesiredNumberScheduled == status.UpdatedNumberScheduled {
			ready = true
			break
		}
	}

	s.workloadsReady = ready
	if ready {
		s.workloadsReadyGauge.Set(1)
	} else {
		s.workloadsReadyGauge.Set(0)
	}
	return nil
}

func ownNamespace() string {
	b, err := os.ReadFile("/var/run/secrets/kubernetes.io/serviceaccount/namespace")
	if err != nil {
		return "nais"
	}
	return strings.TrimSpace(string(b))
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
	patch[0].Path = fmt.Sprintf("/metadata/annotations/%s", strings.ReplaceAll(annotation, "/", "~1"))

	if paused {
		patch[0].Value = "true"
	} else {
		patch[0].Value = "false"
	}
	return patch
}
