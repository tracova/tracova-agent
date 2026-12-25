package main

import (
	"encoding/json"
	"slices"
	"strings"
)

const agentService = "tracova-agent"

// config is the Collector's configuration for the sources that run. It holds
// the key and passwords, so it stays in memory.
func config(s *Settings, list []source) string {
	receivers, processors, pipelines := m{}, m{
		"memory_limiter": m{"check_interval": "1s", "limit_mib": 160, "spike_limit_mib": 40},
	}, m{}
	for _, src := range list {
		for name, p := range src.parts {
			var in []string
			for kind, cfg := range p.receivers {
				id := kind + "/" + name
				receivers[id] = cfg
				in = append(in, id)
			}
			slices.Sort(in)
			steps := []string{"memory_limiter"}
			add := func(kind string, cfg m) {
				id := kind + "/" + name
				processors[id] = cfg
				steps = append(steps, id)
			}
			if p.logs {
				add("resource", m{"attributes": attributes(s, p)})
				pipelines["logs/"+name] = m{"receivers": in, "processors": steps, "exporters": []string{"otlp_http/logs"}}
				continue
			}
			if len(p.filter) > 0 {
				add("filter", m{"error_mode": "ignore", "metrics": m{"datapoint": p.filter}})
			}
			if len(p.metricOps) > 0 {
				add("metrics_transform", m{"transforms": p.metricOps})
			}
			add("resource", m{"attributes": attributes(s, p)})
			if name != "applications" {
				// The start these receivers give is the agent's own. Tracova
				// reads "unknown" as: count from the first value on. So a
				// restart of the agent neither adds a counter's total again nor
				// loses what was counted meanwhile.
				add("transform", m{"error_mode": "ignore", "metric_statements": []string{"set(datapoint.start_time_unix_nano, 0)"}})
			}
			pipelines["metrics/"+name] = m{"receivers": in, "processors": steps, "exporters": []string{"otlp_http"}}
		}
	}
	exporters := m{"otlp_http": sendTo(s, m{"sizer": "items", "queue_size": 50000, "batch": m{"flush_timeout": "5s", "min_size": 1000, "max_size": 2000}})}
	if s.Logs != nil {
		// Counted in bytes, because Tracova takes 1 MB at once. A full queue makes
		// the reader wait and loses nothing: Docker still has the log.
		exporters["otlp_http/logs"] = sendTo(s, m{"sizer": "bytes", "queue_size": 16 << 20, "block_on_overflow": true,
			"batch": m{"flush_timeout": "5s", "min_size": 256 << 10, "max_size": 900 << 10}})
	}
	doc, err := json.Marshal(m{
		"receivers":  receivers,
		"processors": processors,
		"exporters":  exporters,
		"service": m{
			"pipelines": pipelines,
			// No page of its own, so no open port; warnings go to the log.
			"telemetry": m{"metrics": m{"level": "none"}, "logs": m{"level": "warn", "encoding": "console", "disable_stacktrace": true, "disable_caller": true, "disable_zap_resource": true}},
		},
	})
	if err != nil {
		panic(err) // maps of strings and numbers
	}
	// The Collector would replace ${NAME}; a password may contain that.
	return strings.ReplaceAll(string(doc), "$", "$$")
}

// sendTo is an exporter to Tracova with a queue of its own.
func sendTo(s *Settings, queue m) m {
	queue["enabled"], queue["num_consumers"] = true, 2
	return m{"endpoint": s.URL + otlpPath, "headers": m{"x-tracova-key": s.Key}, "compression": "gzip", "timeout": "15s",
		"retry_on_failure": m{"enabled": true, "initial_interval": "5s", "max_interval": "60s", "max_elapsed_time": "1h"}, "sending_queue": queue}
}

func attributes(s *Settings, p part) []m {
	var out []m
	for _, k := range p.dropAttrs {
		out = append(out, m{"key": k, "action": "delete"})
	}
	out = append(out, m{"key": "deployment.environment.name", "value": s.Environment, "action": "upsert"})
	// On everything, or the postgres of two servers would be one series.
	out = append(out, m{"key": "host.name", "value": s.HostName, "action": "upsert"})
	for k, v := range p.resource {
		out = append(out, m{"key": k, "value": v, "action": "upsert"})
	}
	slices.SortFunc(out, func(a, b m) int { return strings.Compare(a["key"].(string), b["key"].(string)) })
	return out
}
