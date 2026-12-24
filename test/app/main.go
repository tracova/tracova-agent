// A sample application for the agent's test: a /metrics page as text, whose
// numbers a test can set. GET /set?failures=3 changes them, /reset starts
// again from zero, as a restart would.
package main

import (
	"fmt"
	"net/http"
	"sync"
)

func main() {
	var mu sync.Mutex
	n := map[string]string{"orders": "5000"}
	http.HandleFunc("/set", func(_ http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		for k, v := range r.URL.Query() {
			n[k] = v[0]
		}
	})
	http.HandleFunc("/reset", func(http.ResponseWriter, *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		n = map[string]string{"orders": "0"}
	})
	http.HandleFunc("/health", func(w http.ResponseWriter, _ *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		if n["down"] == "1" {
			w.WriteHeader(http.StatusServiceUnavailable)
		}
	})
	http.HandleFunc("/metrics", func(w http.ResponseWriter, _ *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		w.Header().Set("Content-Type", "text/plain; version=0.0.4")
		_, _ = fmt.Fprintf(w, "# TYPE orders_placed_total counter\norders_placed_total{method=\"card\"} %s\n", n["orders"])
		if v := n["failures"]; v != "" { // appears with its first count, as most counters with labels do
			_, _ = fmt.Fprintf(w, "# TYPE payment_failures_total counter\npayment_failures_total{reason=\"declined\"} %s\n", v)
		}
		_, _ = fmt.Fprint(w, "# TYPE noise gauge\nnoise 1\n# TYPE old_summary summary\nold_summary{quantile=\"0.5\"} 1\nold_summary_sum 1\nold_summary_count 1\n")
	})
	panic(http.ListenAndServe(":8080", nil))
}
