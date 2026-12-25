//go:build docker

package test

import (
	"compress/gzip"
	"fmt"
	"io"
	"net/http"
	"slices"
	"strings"
	"sync"
	"time"

	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/pmetric"
	"go.opentelemetry.io/collector/pdata/pmetric/pmetricotlp"
)

// sink stands in for Tracova: it keeps the last point of every series.
type sink struct {
	mu     sync.Mutex
	series map[string]point  // "service metric label=value …"
	full   map[string]bool   // the same with every resource attribute: what is stored apart
	logs   map[string][]said // by service
	away   time.Time         // until then it refuses logs, as when Tracova is down
	turned int               // how many requests it refused
	bad    []string
}

type point struct {
	value      float64
	start      uint64
	at         time.Time
	cumulative bool
	resource   map[string]any
}

func (s *sink) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	s.mu.Lock()
	defer s.mu.Unlock()
	const otlp = "/api/v1/ingest/otlp/v1/"
	if (r.URL.Path != otlp+"metrics" && r.URL.Path != otlp+"logs") || r.Header.Get("x-tracova-key") != "test-public-key" {
		s.bad = append(s.bad, "a request to "+r.URL.Path+" or without the key")
	}
	if r.Header.Get("Content-Type") == "application/json" { // the knock at the start
		_, _ = w.Write([]byte("{}"))
		return
	}
	body := io.Reader(r.Body)
	if r.Header.Get("Content-Encoding") == "gzip" {
		body, _ = gzip.NewReader(r.Body)
	}
	b, _ := io.ReadAll(body)
	w.Header().Set("Content-Type", "application/x-protobuf")
	if len(b) > 1<<20 {
		s.bad = append(s.bad, fmt.Sprintf("a request of %d bytes", len(b)))
	}
	if r.URL.Path == otlp+"logs" {
		if time.Now().Before(s.away) {
			s.turned++
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		s.entries(b)
		return
	}
	req := pmetricotlp.NewExportRequest()
	if err := req.UnmarshalProto(b); err != nil {
		s.bad = append(s.bad, err.Error())
	}
	for _, rm := range req.Metrics().ResourceMetrics().All() {
		for _, sm := range rm.ScopeMetrics().All() {
			for _, m := range sm.Metrics().All() {
				s.metric(rm.Resource().Attributes(), m)
			}
		}
	}
}

func (s *sink) metric(resource pcommon.Map, m pmetric.Metric) {
	var points pmetric.NumberDataPointSlice
	cumulative := false
	switch m.Type() {
	case pmetric.MetricTypeGauge:
		points = m.Gauge().DataPoints()
	case pmetric.MetricTypeSum:
		points = m.Sum().DataPoints()
		cumulative = m.Sum().AggregationTemporality() == pmetric.AggregationTemporalityCumulative
	default:
		s.bad = append(s.bad, "a metric of type "+m.Type().String()+": "+m.Name())
		return
	}
	if s.series == nil {
		s.series, s.full = map[string]point{}, map[string]bool{}
	}
	for _, p := range points.All() {
		v := p.DoubleValue()
		if p.ValueType() == pmetric.NumberDataPointValueTypeInt {
			v = float64(p.IntValue())
		}
		service, _ := resource.Get("service.name")
		key := service.AsString() + " " + m.Name()
		if c, ok := resource.Get("container.name"); ok {
			key += " container.name=" + c.AsString()
		}
		if d, ok := resource.Get("postgresql.database.name"); ok {
			key += " postgresql.database.name=" + d.AsString()
		}
		if l := labels(p.Attributes()); l != "" {
			key += " " + l
		}
		s.series[key] = point{v, uint64(p.StartTimestamp()), time.Now(), cumulative, resource.AsRaw()}
		s.full[key+" | "+labels(resource)] = true
	}
}

func labels(a pcommon.Map) string {
	var out []string
	for k, v := range a.All() {
		out = append(out, k+"="+v.AsString())
	}
	slices.Sort(out)
	return strings.Join(out, " ")
}

func (s *sink) last(key string) (point, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	p, ok := s.series[key]
	return p, ok
}

// names are the metrics that a service sends.
func (s *sink) names(service string) string {
	s.mu.Lock()
	defer s.mu.Unlock()
	var out []string
	for key := range s.series {
		if f := strings.Fields(key); f[0] == service {
			out = append(out, f[1])
		}
	}
	slices.Sort(out)
	return strings.Join(slices.Compact(out), " ")
}

// budget counts what is stored apart: for the server, and for each container.
func (s *sink) budget() (server int, containers map[string]int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	containers = map[string]int{}
	for key := range s.full {
		if !strings.HasPrefix(key, "tracova-agent ") {
			continue
		}
		if _, after, ok := strings.Cut(key, " container.name="); ok {
			containers[strings.Fields(after)[0]]++
		} else {
			server++
		}
	}
	return server, containers
}

// wrong is what should not have been sent at all.
func (s *sink) wrong() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	bad := slices.Clone(s.bad)
	for key, p := range s.series {
		if p.resource["deployment.environment.name"] != "production" {
			bad = append(bad, "without an environment: "+key)
		}
		if p.resource["host.name"] != "test-server" {
			bad = append(bad, "without the server's name: "+key)
		}
		if _, ok := p.resource["container.id"]; ok {
			bad = append(bad, "changes with every start: "+key)
		}
	}
	slices.Sort(bad)
	return strings.Join(slices.Compact(bad), "\n")
}

func (s *sink) String() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	var out []string
	for key, p := range s.series {
		out = append(out, fmt.Sprintf("%s = %v  %v", key, p.value, p.resource))
	}
	slices.Sort(out)
	return "received:\n" + strings.Join(out, "\n")
}
