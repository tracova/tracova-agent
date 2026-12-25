package main

import (
	"context"
	"net/http"
	"net/http/httptest"
	"net/url"
	"regexp"
	"runtime"
	"strings"
	"testing"
)

func full() *Settings {
	pg, _ := url.Parse("postgres://u@db:5432/shop")
	pg.User = url.UserPassword("u", "pa$$ss${HOME}")
	rd, _ := url.Parse("redis://:pw@cache:6379")
	return &Settings{URL: "https://tracova.example", Key: "pk", Environment: "production", Interval: "60s", HostName: "db-1", HostRoot: "/", DockerHost: "unix:///var/run/docker.sock",
		Postgres: pg, Redis: rd, Kafka: &Kafka{Brokers: []string{"k:9092"}, Username: "u", Password: "p", Mechanism: "PLAIN", TLS: true},
		HealthChecks: []Target{{"api", "http://api/health"}, {"web", "http://web/"}}, Scrape: []Target{{"orders", "orders:9090"}}, Keep: []string{"orders_placed", "http_*"},
		Logs: &Logs{Skip: []string{"noisy-*"}, PerMinute: 300, Self: []string{"0123456789ab"}}}
}

// The Collector itself judges the configuration of every source at once.
func TestConfigIsValid(t *testing.T) {
	s := full()
	if runtime.GOOS != "linux" { // where the server's own numbers can't be read
		s.HostRoot = ""
	}
	for _, src := range sources(s) {
		if src.name == "server" && s.HostRoot == "" {
			continue
		}
		if src.off != "" {
			t.Errorf("%s is off: %s", src.name, src.off)
		}
	}
	for _, s.Interval = range []string{"60s", "5s"} {
		c, err := collector(config(s, sources(s)))
		if err != nil {
			t.Fatal(err)
		}
		if err := c.DryRun(context.Background()); err != nil {
			t.Fatal(err)
		}
	}
}

// Nothing listens, and a dollar sign in a password stays one.
func TestConfigKeepsToItself(t *testing.T) {
	cfg := config(full(), sources(full()))
	if !strings.Contains(cfg, "pa$$$$ss$${HOME}") {
		t.Error("a password with a dollar sign is not escaped")
	}
	if !strings.Contains(cfg, `"metrics":{"level":"none"}`) || strings.Contains(cfg, "extensions") {
		t.Error("the Collector would open a port")
	}
}

func TestSourcesSayWhyTheyAreOff(t *testing.T) {
	for _, src := range sources(&Settings{Scrape: []Target{{"a", "b:1"}}}) {
		if src.off == "" || len(src.parts) > 0 {
			t.Errorf("%s: %q", src.name, src.off)
		}
	}
}

func TestDevicesCountedOnce(t *testing.T) {
	for pattern, want := range map[string]map[string]bool{
		partDisks: {"sda": false, "sda1": true, "nvme0n1": false, "nvme0n1p2": true, "vda": false, "vda15": true,
			"mmcblk0": false, "mmcblk0p1": true, "dm-0": true, "loop3": true, "md0": true},
		innerNets: {"eth0": false, "ens3": false, "enp0s31f6": false, "wlan0": false, "wg0": false,
			"lo": true, "docker0": true, "br-1f2e": true, "veth12ab": true},
		innerMounts: {"/": false, "/data": false, "/boot": false, "/var/lib/postgresql": false, "/development": false,
			"/var/lib/docker/overlay2/x/merged": true, "/run/user/0": true, "/snap/core/1": true},
	} {
		re := regexp.MustCompile(pattern)
		for name, out := range want {
			if re.MatchString(name) != out {
				t.Errorf("%s: left out %v, want %v", name, !out, out)
			}
		}
	}
}

func TestKeepPattern(t *testing.T) {
	re := regexp.MustCompile("^(?:" + keepPattern([]string{"orders_placed", "http_*"}) + ")$")
	for name, want := range map[string]bool{"orders_placed": true, "orders_placed_total": true, "orders_placed_bucket": true,
		"orders_placed_by_card": false, "http_requests_total": true, "go_goroutines": false} {
		if re.MatchString(name) != want {
			t.Errorf("%s: want %v", name, want)
		}
	}
}

func TestKnock(t *testing.T) {
	code := 200
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("x-tracova-key") != "pk" || r.URL.Path != "/api/v1/ingest/otlp/v1/metrics" {
			t.Errorf("%s %v", r.URL.Path, r.Header)
		}
		w.WriteHeader(code)
		_, _ = w.Write([]byte(`{"code":16,"message":"INGEST_KEY_REVOKED: revoked"}`))
	}))
	defer srv.Close()
	s := &Settings{URL: srv.URL, Key: "pk"}
	if err := knock(context.Background(), s); err != nil {
		t.Error(err)
	}
	if code = 401; !strings.Contains(knock(context.Background(), s).Error(), "INGEST_KEY_REVOKED") {
		t.Error("the reason is lost")
	}
	if code = 503; knock(context.Background(), s) == nil {
		t.Error("a 503 is not a success")
	}
}
