//go:build docker

// The image as the README starts it, against real Postgres, Redis, Kafka and
// an application: go test -tags docker ./test
package test

import (
	"fmt"
	"net"
	"net/http"
	"os"
	"os/exec"
	"regexp"
	"strings"
	"testing"
	"time"
)

var sinkPort string

func compose(t *testing.T, args ...string) string {
	t.Helper()
	cmd := exec.Command("docker", append([]string{"compose", "-f", "compose.yml"}, args...)...)
	cmd.Env = append(os.Environ(), "SINK="+sinkPort)
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("docker compose %s: %v\n%s", strings.Join(args, " "), err, out)
	}
	return string(out)
}

func eventually(t *testing.T, what string, within time.Duration, ok func() bool) {
	t.Helper()
	until(t, what, time.Now().Add(within), ok)
}

func until(t *testing.T, what string, end time.Time, ok func() bool) {
	t.Helper()
	for ; ; time.Sleep(time.Second) {
		if ok() {
			return
		}
		if time.Now().After(end) {
			t.Errorf("not in time: %s", what)
			return
		}
	}
}

func TestImage(t *testing.T) {
	got := &sink{}
	l, err := net.Listen("tcp", ":0")
	if err != nil {
		t.Fatal(err)
	}
	go func() { _ = http.Serve(l, got) }()
	_, sinkPort, _ = net.SplitHostPort(l.Addr().String())

	if out, err := exec.Command("../build.sh").CombinedOutput(); err != nil {
		t.Fatalf("build.sh: %v\n%s", err, out)
	}
	if out, err := exec.Command("docker", "build", "-q", "-t", "tracova/agent:test", "..").CombinedOutput(); err != nil {
		t.Fatalf("docker build: %v\n%s", err, out)
	}
	t.Cleanup(func() {
		if t.Failed() {
			t.Log(compose(t, "logs", "agent"))
			t.Log(got.String())
		}
		compose(t, "down", "-v", "--timeout", "1")
	})
	compose(t, "up", "-d", "--wait", "app", "postgres", "redis", "kafka")
	const sh = "/opt/kafka/bin/"
	compose(t, "exec", "-T", "kafka", "sh", "-c", "for i in 1 2 3; do echo m$i; done | "+sh+"kafka-console-producer.sh --bootstrap-server localhost:9092 --topic jobs && "+
		sh+"kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic jobs --group billing --from-beginning --max-messages 1 >/dev/null")
	compose(t, "up", "-d", "talker", "terminal", "quiet", "mute")
	time.Sleep(2 * time.Second) // so that something was written before the agent came
	began := time.Now()
	compose(t, "up", "-d", "agent", "loud")

	// 1. Every source reports, with believable values.
	time.Sleep(3 * time.Second)
	if compose(t, "ps", "-q", "--status", "running", "agent") == "" {
		t.Fatal("the agent stopped")
	}
	deadline := time.Now().Add(45 * time.Second) // for all of them together
	between := func(lo, hi float64) func(float64) bool { return func(v float64) bool { return v >= lo && v <= hi } }
	for key, ok := range map[string]func(float64) bool{
		"tracova-agent system.cpu.utilization":                                                between(0.0001, 1),
		"tracova-agent system.memory.utilization":                                             between(0.01, 1),
		"tracova-agent system.memory.limit":                                                   between(1<<28, 1<<45),
		"tracova-agent system.cpu.load_average.1m":                                            between(0, 1000),
		"tracova-agent system.uptime":                                                         between(1, 1e9),
		"tracova-agent system.disk.io direction=write":                                        between(1, 1e18),
		"tracova-agent system.network.io direction=receive":                                   between(1, 1e18),
		"tracova-agent container.restarts container.name=tracova-agent-test-app-1":            between(0, 0),
		"tracova-agent container.memory.usage.total container.name=tracova-agent-test-app-1":  between(1<<20, 1<<33),
		"tracova-agent container.memory.percent container.name=tracova-agent-test-agent-1":    between(1, 95),
		"tracova-agent container.cpu.utilization container.name=tracova-agent-test-app-1":     between(0, 6400),
		"tracova-agent container.state.health.status container.name=tracova-agent-test-app-1": between(0, 0),
		"tracova-agent container.uptime container.name=tracova-agent-test-app-1":              between(1, 1e6),
		"postgres postgresql.connection.max":                                                  between(100, 100),
		"postgres postgresql.db_size postgresql.database.name=postgres":                       between(1<<20, 1<<30),
		"postgres postgresql.backends postgresql.database.name=postgres":                      between(1, 50),
		"postgres postgresql.deadlocks postgresql.database.name=postgres":                     between(0, 0),
		"redis redis.maxmemory":                                                               between(50<<20, 50<<20),
		"redis redis.memory.used":                                                             between(1, 50<<20),
		"redis redis.clients.connected":                                                       between(1, 50),
		"redis redis.keys.evicted":                                                            between(0, 0),
		"kafka kafka.brokers":                                                                 between(1, 1),
		"kafka kafka.consumer_group.lag_sum group=billing":                                    between(2, 2),
		"up httpcheck.status":                                                                 between(1, 1),
		"up httpcheck.duration":                                                               between(0, 5000),
		"gone httpcheck.status":                                                               between(0, 0),
		"closed httpcheck.status":                                                             between(0, 0),
		"orders up":                                                                           between(1, 1),
		"dead up":                                                                             between(0, 0),
		"orders orders_placed_total method=card":                                              between(5000, 5000),
	} {
		until(t, key, deadline, func() bool { p, there := got.last(key); return there && ok(p.value) })
	}

	if t.Failed() {
		return // what follows would only fail too
	}

	// 2. Nothing else, and few of each.
	if s := got.names("orders"); s != "orders_placed_total up" {
		t.Errorf("the application sends %s", s)
	}
	server, containers := got.budget()
	if server == 0 || server > 15 {
		t.Errorf("a server makes %d series, at most 15", server)
	}
	for name, n := range containers {
		if n > 8 {
			t.Errorf("container %s makes %d series, at most 8", name, n)
		}
	}
	t.Logf("%d series for the server, %d containers", server, len(containers))
	if bad := got.wrong(); bad != "" {
		t.Error(bad)
	}

	checkLogs(t, got, began)
	checkOutage(t, got)

	// 3. Counters say "start unknown", so a restart of the agent starts nothing anew.
	p, _ := got.last("tracova-agent system.network.io direction=receive")
	if p.start != 0 || !p.cumulative {
		t.Errorf("the network counter starts at %d, cumulative %v", p.start, p.cumulative)
	}
	compose(t, "restart", "--timeout", "5", "agent", "talker")
	at := time.Now()
	eventually(t, "a point after the restart", 60*time.Second, func() bool {
		q, _ := got.last("tracova-agent system.network.io direction=receive")
		return q.at.After(at) && q.value >= p.value && q.start == 0
	})

	checkOnce(t, got, at)

	// 4. An unhealthy container, and an application that answers 503.
	port := strings.TrimSpace(compose(t, "port", "app", "8080"))
	if r, err := http.Get("http://" + port + "/set?down=1&failures=1"); err != nil {
		t.Fatal(err)
	} else {
		_ = r.Body.Close()
	}
	for _, c := range []struct {
		key  string
		want float64
	}{{"up httpcheck.status", 0}, {"tracova-agent container.state.health.status container.name=tracova-agent-test-app-1", 1},
		{"orders payment_failures_total reason=declined", 1}} {
		eventually(t, fmt.Sprintf("%s = %v", c.key, c.want), 40*time.Second, func() bool { p, ok := got.last(c.key); return ok && p.value == c.want })
	}

	// 5. It keeps its secrets and opens no port. Those of the image's first
	// process are what /proc says; the image has no shell to ask.
	logs := compose(t, "logs", "agent")
	if regexp.MustCompile(`s3cret|test-public-key`).MatchString(logs) {
		t.Error("the log holds a secret")
	}
	if !strings.Contains(logs, "Tracova accepted the key") {
		t.Error("the log does not say that the key works")
	}
	id := strings.TrimSpace(compose(t, "ps", "-q", "agent"))
	out, err := exec.Command("docker", "run", "--rm", "--network", "container:"+id, "redis:7.4-alpine", "cat", "/proc/net/tcp", "/proc/net/tcp6").CombinedOutput()
	if err != nil {
		t.Fatalf("%v\n%s", err, out)
	}
	for _, line := range strings.Split(string(out), "\n") {
		// 0A is LISTEN. Docker's own resolver listens on 127.0.0.11.
		if f := strings.Fields(line); len(f) > 3 && f[3] == "0A" && !strings.HasPrefix(f[1], "0B00007F") {
			t.Errorf("a port is open: %s", line)
		}
	}
	mem, _ := exec.Command("docker", "stats", "--no-stream", "--format", "{{.MemUsage}} {{.CPUPerc}}", id).Output()
	size, _ := exec.Command("docker", "image", "inspect", "tracova/agent:test", "--format", "{{.Size}}").Output()
	t.Logf("memory and CPU %s, image %s bytes", strings.TrimSpace(string(mem)), strings.TrimSpace(string(size)))
}

// A key that Tracova refuses stops the agent, with the reason.
func TestRefusedKey(t *testing.T) {
	l, err := net.Listen("tcp", ":0")
	if err != nil {
		t.Fatal(err)
	}
	go func() {
		_ = http.Serve(l, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusUnauthorized)
			_, _ = w.Write([]byte(`{"message":"INGEST_KEY_INVALID"}`))
		}))
	}()
	_, port, _ := net.SplitHostPort(l.Addr().String())
	out, err := exec.Command("docker", "run", "--rm", "--read-only", "--add-host", "host.docker.internal:host-gateway", "-v", "/:/host:ro",
		"-e", "TRACOVA_URL=http://host.docker.internal:"+port, "-e", "TRACOVA_KEY=wrong-key", "tracova/agent:test").CombinedOutput()
	if err == nil || !strings.Contains(string(out), "Tracova refused the key: INGEST_KEY_INVALID") || strings.Contains(string(out), "wrong-key") {
		t.Errorf("%v\n%s", err, out)
	}
}
