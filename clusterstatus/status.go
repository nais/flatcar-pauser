package clusterstatus

import (
	"encoding/json"
	"time"

	pauser "github.com/nais/flatcar-pauser"
)

type Status struct {
	Cluster       string    `json:"cluster"`
	OldestVersion string    `json:"oldestVersion"`
	NodesReady    bool      `json:"nodesReady"`
	CanaryRunning *bool     `json:"canaryRunning"`
	CephHealthy   *bool     `json:"cephHealthy"`
	InternalErr   bool      `json:"internalErr"`
	LastRun       time.Time `json:"lastRun"`
}

func (s *Status) Encode() ([]byte, error) {
	return json.Marshal(s)
}

func (s *Status) Length() int {
	b, err := s.Encode()
	if err != nil {
		return 0
	}
	return len(b)
}

func (s *Status) AllOK(cfg pauser.Checks) bool {

	if !s.NodesReady || s.InternalErr {
		return false
	}
	if !cfg.DisableCanary || s.CanaryRunning != nil && !*s.CanaryRunning {
		return false
	}
	if !cfg.DisableCeph || s.CephHealthy != nil && !*s.CephHealthy {
		return false
	}

	return true
}
