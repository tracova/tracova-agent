package main

import (
	"fmt"
	"strings"
	"time"
)

type m = map[string]any

// source is one thing the agent can measure, as a pipeline of its own: one
// that fails does not stop the others.
type source struct {
	name string
	// off says why it does not run; empty when it does.
	off string
	// note is said about a source that runs.
	note string
	// parts are its pipelines by name.
	parts map[string]part
}

type part struct {
	receivers m
	// steps change what was received; OTTL statements per context.
	filter    []string // drop data points for which one of these holds
	metricOps []m      // metricstransform: add up, rename
	resource  m        // attributes of the sender: its service.name
	dropAttrs []string // resource attributes that are noise, or change with every start
	logs      bool     // it makes log entries, not metrics
}

func sources(s *Settings) []source {
	return []source{host(s), docker(s), logs(s), postgres(s), redis(s), kafka(s), checks(s), scrape(s)}
}

func enabled(names ...string) m {
	out := m{}
	for _, n := range names {
		out[n] = m{"enabled": true}
	}
	return out
}

func disabled(names ...string) m {
	out := m{}
	for _, n := range names {
		out[n] = m{"enabled": false}
	}
	return out
}

func merge(ms ...m) m {
	out := m{}
	for _, x := range ms {
		for k, v := range x {
			out[k] = v
		}
	}
	return out
}

// sum adds a metric's series up, keeping the labels named.
func sum(metric string, keep ...string) m {
	if keep == nil {
		keep = []string{}
	}
	return m{"include": metric, "action": "update", "operations": []m{{"action": "aggregate_labels", "label_set": keep, "aggregation_type": "sum"}}}
}

// Devices that are part of another one, or not real: counting them would
// count the same bytes twice.
const (
	partDisks   = `^(loop|ram|zram|sr|fd|dm-|md)\d+$|^(sd|vd|xvd|hd)[a-z]+\d+$|^(nvme\d+n\d+|mmcblk\d+)p\d+$`
	innerNets   = `^(lo|docker\d*|br-.*|veth.*|virbr.*|cni.*|flannel.*|cali.*|cilium.*|lxc.*|tunl.*|kube-.*|dummy.*|ifb.*)$`
	innerMounts = `^/(proc|sys|dev|run|var/lib/docker|var/lib/containerd|var/lib/containers|var/snap|snap|boot/efi)($|/.*)`
)

// host measures the server: CPU, memory, disks, network and load.
func host(s *Settings) source {
	src := source{name: "server"}
	if s.HostRoot == "" {
		src.off = "mount the server's disk to see it: -v /:/host:ro"
		return src
	}
	scrapers := m{
		"cpu":    m{"metrics": merge(disabled("system.cpu.time", "system.cpu.logical.count"), enabled("system.cpu.utilization"))},
		"memory": m{"metrics": merge(disabled("system.memory.usage"), enabled("system.memory.utilization", "system.memory.limit"))},
		"filesystem": m{
			"metrics":              merge(disabled("system.filesystem.usage", "system.filesystem.inodes.usage"), enabled("system.filesystem.utilization")),
			"exclude_mount_points": m{"match_type": "regexp", "mount_points": []string{innerMounts}},
			"exclude_fs_types":     m{"match_type": "strict", "fs_types": []string{"overlay", "squashfs", "tmpfs", "devtmpfs", "iso9660", "erofs", "autofs", "nsfs"}},
		},
		"disk": m{
			"metrics": disabled("system.disk.io_time", "system.disk.merged", "system.disk.operation_time", "system.disk.operations", "system.disk.pending_operations", "system.disk.weighted_io_time"),
			"exclude": m{"match_type": "regexp", "devices": []string{partDisks}},
		},
		// The numbers of the server's network, not the container's: HOST_PROC in
		// the Dockerfile sees to that.
		"network": m{
			"metrics": disabled("system.network.connections", "system.network.dropped", "system.network.errors", "system.network.packets"),
			"exclude": m{"match_type": "regexp", "interfaces": []string{innerNets}},
		},
		"load":   m{"metrics": disabled("system.cpu.load_average.5m", "system.cpu.load_average.15m")},
		"system": m{},
	}
	src.parts = map[string]part{
		"server": {
			receivers: m{"host_metrics": m{"collection_interval": s.Interval, "root_path": s.HostRoot, "scrapers": scrapers}},
			filter: []string{
				`metric.name == "system.cpu.utilization" and (attributes["state"] == "idle" or attributes["state"] == "wait")`,
				`metric.name == "system.memory.utilization" and attributes["state"] != "used"`,
			},
			metricOps: []m{sum("system.cpu.utilization"), sum("system.memory.utilization"), sum("system.disk.io", "direction"), sum("system.network.io", "direction"),
				{"include": "system.filesystem.utilization", "action": "update", "operations": []m{{"action": "aggregate_labels", "label_set": []string{"mountpoint"}, "aggregation_type": "max"}}}},
			resource: m{"service.name": agentService},
		},
	}
	src.note = "CPU, memory, disk and network of " + s.HostName
	return src
}

// docker measures the containers of the server.
func docker(s *Settings) source {
	src := source{name: "containers"}
	if s.DockerHost == "" {
		src.off = "mount Docker's socket to see them: -v /var/run/docker.sock:/var/run/docker.sock:ro"
		return src
	}
	if s.DockerGone != "" {
		src.off = "Docker does not answer; restart the agent when it does: " + s.DockerGone
		return src
	}
	src.parts = map[string]part{"containers": {
		receivers: m{"docker_stats": m{"endpoint": s.DockerHost, "collection_interval": s.Interval, "timeout": "20s", "metrics": merge(
			disabled("container.blockio.io_service_bytes_recursive", "container.cpu.usage.kernelmode", "container.cpu.usage.total", "container.cpu.usage.usermode",
				"container.memory.file", "container.memory.total_cache", "container.memory.usage.limit", "container.network.io.usage.rx_bytes",
				"container.network.io.usage.rx_dropped", "container.network.io.usage.tx_bytes", "container.network.io.usage.tx_dropped"),
			enabled("container.restarts", "container.state.health.status", "container.uptime"))}},
		// 1 when unhealthy; a container without a health check has no value.
		filter:    []string{`metric.name == "container.state.health.status" and attributes["container.state.health.state"] != "unhealthy"`},
		metricOps: []m{sum("container.state.health.status")},
		resource:  m{"service.name": agentService},
		dropAttrs: []string{"container.id", "container.hostname", "container.image.name", "container.runtime"},
	}}
	src.note = "CPU, memory, restarts and health of each container on " + s.HostName
	return src
}

// logs are what the containers write.
func logs(s *Settings) source {
	src := source{name: "logs"}
	switch {
	case s.Logs == nil:
		src.off = "set LOGS=on to send what your containers write"
		return src
	case s.DockerHost == "":
		src.off = "mount Docker's socket to read them: -v /var/run/docker.sock:/var/run/docker.sock:ro"
		return src
	case s.DockerGone != "":
		src.off = "Docker does not answer; restart the agent when it does: " + s.DockerGone
		return src
	}
	src.parts = map[string]part{"logs": {logs: true, receivers: m{"container_logs": m{"endpoint": s.DockerHost, "self": s.Logs.Self,
		"only": s.Logs.Only, "skip": s.Logs.Skip, "per_minute": s.Logs.PerMinute}}}}
	whose := "every container"
	if len(s.Logs.Only) > 0 {
		whose = strings.Join(s.Logs.Only, ", ")
	}
	if len(s.Logs.Skip) > 0 {
		whose += " except " + strings.Join(s.Logs.Skip, ", ")
	}
	src.note = fmt.Sprintf("of %s, up to %d entries a minute each", whose, s.Logs.PerMinute)
	return src
}

func postgres(s *Settings) source {
	src := source{name: "postgres"}
	u := s.Postgres
	if u == nil {
		src.off = "set POSTGRES_URL"
		return src
	}
	pw, _ := u.User.Password()
	r := m{"endpoint": u.Host, "username": u.User.Username(), "password": pw, "collection_interval": s.Interval,
		"tls": tls(u.Query().Get("sslmode")), "metrics": merge(enabled("postgresql.deadlocks"),
			disabled("postgresql.bgwriter.buffers.allocated", "postgresql.bgwriter.buffers.writes", "postgresql.bgwriter.checkpoint.count", "postgresql.bgwriter.duration",
				"postgresql.bgwriter.maxwritten", "postgresql.blocks_read", "postgresql.commits", "postgresql.database.count", "postgresql.index.scans", "postgresql.index.size",
				"postgresql.operations", "postgresql.replication.data_delay", "postgresql.rollbacks", "postgresql.rows", "postgresql.table.count", "postgresql.table.size",
				"postgresql.table.vacuum.count", "postgresql.wal.age", "postgresql.wal.lag"))}
	if db := strings.Trim(u.Path, "/"); db != "" {
		r["databases"] = []string{db}
	}
	src.parts = map[string]part{"postgres": {receivers: m{"postgresql": r}, resource: m{"service.name": "postgres"}, dropAttrs: []string{"server.address", "server.port", "service.instance.id"}}}
	src.note = "connections, size and deadlocks"
	return src
}

// tls follows libpq's sslmode. Without one the connection is not encrypted,
// as inside one server.
func tls(mode string) m {
	switch mode {
	case "require", "prefer":
		return m{"insecure": false, "insecure_skip_verify": true}
	case "verify-ca", "verify-full":
		return m{"insecure": false}
	}
	return m{"insecure": true}
}

func redis(s *Settings) source {
	src := source{name: "redis"}
	u := s.Redis
	if u == nil {
		src.off = "set REDIS_URL"
		return src
	}
	pw, _ := u.User.Password()
	r := m{"endpoint": u.Host, "username": u.User.Username(), "password": pw, "collection_interval": s.Interval,
		"tls": m{"insecure": u.Scheme != "rediss"}, "metrics": merge(enabled("redis.maxmemory"),
			disabled("redis.clients.blocked", "redis.clients.max_input_buffer", "redis.clients.max_output_buffer", "redis.commands", "redis.commands.processed",
				"redis.connections.received", "redis.connections.rejected", "redis.cpu.time", "redis.db.avg_ttl", "redis.db.expires", "redis.db.keys", "redis.keys.expired",
				"redis.keyspace.hits", "redis.keyspace.misses", "redis.latest_fork", "redis.memory.fragmentation_ratio", "redis.memory.lua", "redis.memory.peak",
				"redis.memory.rss", "redis.net.input", "redis.net.output", "redis.rdb.changes_since_last_save", "redis.replication.backlog_first_byte_offset",
				"redis.replication.offset", "redis.slaves.connected", "redis.uptime"))}
	src.parts = map[string]part{"redis": {receivers: m{"redis": r}, resource: m{"service.name": "redis"}, dropAttrs: []string{"redis.version"}}}
	src.note = "memory, evictions and clients"
	return src
}

func kafka(s *Settings) source {
	src := source{name: "kafka"}
	k := s.Kafka
	if k == nil {
		src.off = "set KAFKA_BROKERS"
		return src
	}
	r := m{"brokers": k.Brokers, "scrapers": []string{"brokers", "consumers"}, "collection_interval": s.Interval,
		"metrics": disabled("kafka.consumer_group.lag", "kafka.consumer_group.members", "kafka.consumer_group.offset", "kafka.consumer_group.offset_sum")}
	if k.Username != "" {
		r["auth"] = m{"sasl": m{"username": k.Username, "password": k.Password, "mechanism": k.Mechanism}}
	}
	if k.TLS {
		r["tls"] = m{"insecure": false}
	}
	src.parts = map[string]part{"kafka": {receivers: m{"kafka_metrics": r}, metricOps: []m{sum("kafka.consumer_group.lag_sum", "group")}, resource: m{"service.name": "kafka"}}}
	src.note = "brokers, and how far each consumer group is behind"
	return src
}

// checks asks addresses that only this network reaches. One that Tracova can
// reach itself is better watched by an uptime monitor.
func checks(s *Settings) source {
	src := source{name: "health checks", parts: map[string]part{}}
	if len(s.HealthChecks) == 0 {
		src.off = "set HEALTH_CHECKS to name=url, …"
		return src
	}
	for _, t := range s.HealthChecks {
		src.parts["check-"+t.Name] = part{
			receivers: m{"http_check": m{"collection_interval": s.Interval, "metrics": disabled("httpcheck.error"),
				"targets": []m{{"endpoint": t.Address, "method": "GET", "timeout": "10s"}}}},
			// 1 when the answer was 2xx, else 0.
			filter:    []string{`metric.name == "httpcheck.status" and attributes["http.status_class"] != "2xx"`},
			metricOps: []m{sum("httpcheck.status"), sum("httpcheck.duration")},
			resource:  m{"service.name": t.Name},
		}
	}
	src.note = fmt.Sprintf("%d addresses", len(s.HealthChecks))
	return src
}

// scrape reads the /metrics pages of applications.
func scrape(s *Settings) source {
	src := source{name: "applications"}
	if len(s.Scrape) == 0 {
		src.off = "set SCRAPE_TARGETS to name=host:port, …"
		return src
	}
	if len(s.Keep) == 0 {
		src.off = "name the metrics to keep in SCRAPE_KEEP; everything a page has would use up your quota"
		return src
	}
	timeout := "10s" // never longer than the interval, or Prometheus refuses it
	if d, _ := time.ParseDuration(s.Interval); d < 10*time.Second {
		timeout = s.Interval
	}
	var jobs []m
	for _, t := range s.Scrape {
		jobs = append(jobs, m{"job_name": t.Name, "scrape_interval": s.Interval, "scrape_timeout": timeout,
			// Protobuf says when a counter was created, so its first count is not lost.
			"scrape_protocols":         []string{"PrometheusProto", "OpenMetricsText1.0.0", "OpenMetricsText0.0.1", "PrometheusText0.0.4"},
			"fallback_scrape_protocol": "PrometheusText0.0.4",
			"static_configs":           []m{{"targets": []string{t.Address}}},
			"metric_relabel_configs":   []m{{"source_labels": []string{"__name__"}, "regex": keepPattern(s.Keep), "action": "keep"}}})
	}
	src.parts = map[string]part{"applications": {
		receivers: m{"prometheus": m{"config": m{"scrape_configs": jobs}}},
		// Summaries can't be added up, so Tracova refuses them; a point without
		// a value only says that a series ended.
		filter:    []string{`metric.type == METRIC_DATA_TYPE_SUMMARY`, `IsMatch(metric.name, "^scrape_.*")`, `flags == 1`},
		dropAttrs: []string{"url.scheme", "server.address", "server.port", "service.instance.id"},
	}}
	src.note = fmt.Sprintf("%d /metrics pages", len(s.Scrape))
	return src
}

// keepPattern is a regular expression for the names, and for the series a
// histogram of that name is made of.
func keepPattern(keep []string) string {
	var out []string
	for _, k := range keep {
		if p, ok := strings.CutSuffix(k, "*"); ok {
			out = append(out, p+".*")
		} else {
			out = append(out, k+"(_total|_bucket|_sum|_count)?")
		}
	}
	return strings.Join(out, "|")
}
