package main

import (
	"context"
	"encoding/json"
	"flag"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"sync"
	"time"

	_ "go.uber.org/automaxprocs"
	_ "k8s.io/client-go/plugin/pkg/client/auth/azure"

	pauser "github.com/nais/flatcar-pauser"
	"github.com/nais/flatcar-pauser/clusterstatus"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"gopkg.in/yaml.v3"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"
)

type Config struct {
	PrometheusURL string        `yaml:"prometheusURL"`
	Checks        pauser.Checks `yaml:"checks"`
	KafkaTopic    string        `yaml:"kafkaTopic"`
}

func main() {
	configFile := flag.String("config", "/var/run/secrets/flatcar-pauser.yaml", "Configuration")
	flag.Parse()

	log := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{AddSource: true}))

	if flag.Arg(0) == "probe" {
		log.Info("starting in probe mode")
		if err := runProbe(); err != nil {
			log.Error("probe failed", "error", err)
			os.Exit(1)
		}
		return
	}

	config := readConfig(*configFile, log)

	var (
		k8sConfig *rest.Config
		err       error
	)
	if os.Getenv("KUBECONFIG") == "" {
		k8sConfig, err = rest.InClusterConfig()
	} else {
		k8sConfig, err = clientcmd.BuildConfigFromFlags("", os.Getenv("KUBECONFIG"))
	}
	if err != nil {
		panic(err.Error())
	}

	clientset, err := kubernetes.NewForConfig(k8sConfig)
	if err != nil {
		log.Error("creating kubernetes client", "error", err)
		os.Exit(1)
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()

	healthz := &Healthz{
		k8sClient: clientset,
		log:       log.With("subsystem", "healthz"),
	}
	go healthz.checker(ctx)

	var promClient pauser.PromClient
	if config.PrometheusURL != "" {
		promClient, err = pauser.NewPrometheus(config.PrometheusURL)
		if err != nil {
			log.Error("creating prometheus client", "error", err)
			os.Exit(1)
		}
	}

	clusterStatus, err := configureClusterStatus(config, log.With("subsystem", "kafka"))
	if err != nil {
		log.Error("configuring kafka client", "error", err)
		os.Exit(1)
	}

	if err := clusterStatus.Start(ctx); err != nil {
		log.Error("starting kafka consumer", "error", err)
		os.Exit(1)
	}

	syncer := pauser.New(log.With("subsystem", "syncer"), clientset, promClient, clusterStatus, config.Checks)
	metricsReg := prometheus.NewRegistry()
	if err := syncer.Registry(metricsReg); err != nil {
		log.Error("registering metrics", "error", err)
		os.Exit(1)
	}
	// to support gracefull shutdown
	srvChan := make(chan bool, 1)
	go serveMetrics(ctx, log, metricsReg, healthz, srvChan)
	syncer.Run(ctx)
	<-ctx.Done()

	// Interrupt received, waiting for server to end
	stop()
	log.Info("shutting down gracefully, press Ctrl+C again to force")
	<-srvChan
}

func readConfig(file string, log *slog.Logger) *Config {
	f, err := os.Open(filepath.Clean(file))
	if err != nil {
		log.Error("opening config file", "error", err)
		os.Exit(1)
	}
	defer func() {
		if err := f.Close(); err != nil {
			log.Warn("failed to close config file", "error", err)
		}
	}()

	cfg := &Config{}
	dec := yaml.NewDecoder(f)
	if err := dec.Decode(cfg); err != nil {
		log.Error("decoding config file", "error", err)
		os.Exit(1)
	}

	log.Info("read config", "dependsOnCluster", cfg.Checks.DependsOnCluster)

	return cfg
}

func serveMetrics(ctx context.Context, log *slog.Logger, reg *prometheus.Registry, healthz *Healthz, closeChan chan bool) {
	if err := reg.Register(collectors.NewProcessCollector(collectors.ProcessCollectorOpts{})); err != nil {
		panic(err.Error())
	}
	if err := reg.Register(collectors.NewGoCollector()); err != nil {
		panic(err.Error())
	}

	http.Handle("/metrics", promhttp.HandlerFor(reg, promhttp.HandlerOpts{}))
	http.HandleFunc("/isready", healthz.handle)
	http.HandleFunc("/isalive", healthz.handle)
	srv := http.Server{
		Addr:              ":3000",
		ReadHeaderTimeout: 5 * time.Second,
	}
	go func() {
		if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Error("metrics server failed", "error", err)
		}
	}()
	<-ctx.Done()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := srv.Shutdown(ctx); err != nil {
		log.Error("metrics server shutdown failed", "error", err)
	}
	close(closeChan)
}

type Healthz struct {
	lock       sync.RWMutex
	Kubernetes bool `json:"kubernetes"`
	BigIP      bool `json:"big_ip"`

	k8sClient *kubernetes.Clientset
	log       *slog.Logger
}

func (h *Healthz) checker(ctx context.Context) {
	h.test(ctx)

	ticker := time.NewTicker(10 * time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-ticker.C:
			h.test(ctx)
		case <-ctx.Done():
			return
		}
	}
}

func (h *Healthz) test(ctx context.Context) {
	k8s := true
	if _, err := h.k8sClient.ServerVersion(); err != nil {
		h.log.Error("kubernetes api unhealthy", "error", err)
		k8s = false
	}

	h.lock.Lock()
	defer h.lock.Unlock()
	h.Kubernetes = k8s
}

func (h *Healthz) handle(rw http.ResponseWriter, r *http.Request) {
	h.lock.RLock()
	ok := h.Kubernetes && h.BigIP

	if !ok {
		rw.WriteHeader(http.StatusFailedDependency)
	}

	_ = json.NewEncoder(rw).Encode(h)

	h.lock.RUnlock()
}

func configureClusterStatus(config *Config, log *slog.Logger) (*clusterstatus.Client, error) {
	brokers := strings.Split(os.Getenv("KAFKA_BROKERS"), ",")
	tlsConfig, err := clusterstatus.TLSConfigFromFiles(
		os.Getenv("KAFKA_CERTIFICATE_PATH"),
		os.Getenv("KAFKA_PRIVATE_KEY_PATH"),
		os.Getenv("KAFKA_CA_PATH"),
	)
	if err != nil {
		return nil, err
	}
	return clusterstatus.New(brokers, tlsConfig, config.KafkaTopic, config.Checks.DependsOnCluster, log)
}
