package clusterstatus

import (
	"encoding/json"
	"time"
)

type Status struct {
	Cluster        string    `json:"cluster"`
	OldestVersion  string    `json:"oldestVersion"`
	NodesReady     bool      `json:"nodesReady"`
	WorkloadsReady bool      `json:"workloadsReady"`
	InternalErr    bool      `json:"internalErr"`
	LastRun        time.Time `json:"lastRun"`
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

func (s *Status) AllOK() bool {
	return s.NodesReady && s.WorkloadsReady && !s.InternalErr
}
