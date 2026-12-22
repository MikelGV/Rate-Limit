package controller

import (
	"bytes"
	"fmt"
	"net/http"
)

// ReportingInstances returns the number of gateway instances seen within the
// liveness window at the current clock time.
func (s *Service) ReportingInstances() int {
	now := s.clock.Now()
	s.mu.Lock()
	defer s.mu.Unlock()
	s.pruneLocked(now)
	return len(s.lastSeen)
}

// Metrics returns the controller's operational metrics in Prometheus text
// format.
func (s *Service) Metrics() string {
	var buf bytes.Buffer
	fmt.Fprintf(&buf, "# HELP ratelimit_controller_instances_reporting Number of gateway instances that reported within the controller liveness window.\n")
	fmt.Fprintf(&buf, "# TYPE ratelimit_controller_instances_reporting gauge\n")
	fmt.Fprintf(&buf, "ratelimit_controller_instances_reporting %d\n", s.ReportingInstances())
	return buf.String()
}

// MetricsHandler serves the current controller metrics in Prometheus text
// format.
func (s *Service) MetricsHandler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet && r.Method != http.MethodHead {
			w.Header().Set("Allow", "GET, HEAD")
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
		_, _ = w.Write([]byte(s.Metrics()))
	})
}
