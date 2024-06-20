package pauser

import (
	"context"
	"time"

	"github.com/prometheus/client_golang/api"
	v1 "github.com/prometheus/client_golang/api/prometheus/v1"
	"github.com/prometheus/common/model"
)

// PromClient is a subset of the official prometheus API interface
type PromClient interface {
	// Query performs a query for the given time.
	Query(ctx context.Context, query string, ts time.Time, opts ...v1.Option) (model.Value, v1.Warnings, error)
}

func NewPrometheus(apiURL string) (PromClient, error) {
	client, err := api.NewClient(api.Config{
		Address: apiURL,
	})
	if err != nil {
		return nil, err
	}
	return v1.NewAPI(client), nil
}
