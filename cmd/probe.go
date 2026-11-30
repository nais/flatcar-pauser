package main

import "net/http"

// runProbe serves a trivial readiness endpoint and nothing else.
func runProbe() error {
	mux := http.NewServeMux()
	mux.HandleFunc("/isready", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	})
	return http.ListenAndServe(":8080", mux)
}
