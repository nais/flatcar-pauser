package main

import (
	"net/http"
	"time"
)

// runProbe serves a trivial readiness endpoint and nothing else.
func runProbe() error {
	mux := http.NewServeMux()
	mux.HandleFunc("/isready", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	})

	srv := &http.Server{
		Addr:         ":8080",
		Handler:      mux,
		ReadTimeout:  5 * time.Second,
		WriteTimeout: 10 * time.Second,
		IdleTimeout:  120 * time.Second,
	}

	return srv.ListenAndServe()
}
