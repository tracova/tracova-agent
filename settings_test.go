package main

import (
	"errors"
	"strings"
	"testing"
)

// fake is an environment of variables and files.
func fake(vars, files map[string]string) env {
	return env{
		get: func(k string) string { return vars[k] },
		read: func(p string) ([]byte, error) {
			if s, ok := files[p]; ok {
				return []byte(s), nil
			}
			return nil, errors.New("no such file")
		},
		exists: func(p string) bool { _, ok := files[p]; return ok },
	}
}

func with(vars map[string]string) map[string]string {
	out := map[string]string{"TRACOVA_URL": "https://tracova.example/", "TRACOVA_KEY": "pk_1"}
	for k, v := range vars {
		out[k] = v
	}
	return out
}

func TestLoad(t *testing.T) {
	s, err := load(fake(with(map[string]string{
		"TRACOVA_KEY_FILE": "/run/secrets/key", "POSTGRES_URL": "postgres://u:p%40ss$x@db/shop?sslmode=require", "REDIS_URL": "rediss://:pw@cache:6380",
		"KAFKA_BROKERS": "k1:9092, k2:9092", "KAFKA_USERNAME": "agent", "KAFKA_PASSWORD": "s",
		"HEALTH_CHECKS": "api=http://api:8080/health?a=b, web=http://web/", "SCRAPE_TARGETS": "orders=orders:9090", "SCRAPE_KEEP": "orders_placed,http_*",
	}), map[string]string{"/run/secrets/key": "pk_file\n", "/host/proc/stat": "", "/host/etc/hostname": "db-1\n", dockerSocket: ""}))
	if err != nil {
		t.Fatal(err)
	}
	pw, _ := s.Postgres.User.Password()
	if s.URL != "https://tracova.example" || s.Key != "pk_file" || s.Environment != "production" || s.HostName != "db-1" ||
		s.DockerHost != "unix:///var/run/docker.sock" || s.Postgres.Host != "db:5432" || pw != "p@ss$x" || s.Redis.Host != "cache:6380" ||
		len(s.Kafka.Brokers) != 2 || s.Kafka.Mechanism != "SCRAM-SHA-512" || s.HealthChecks[0].Address != "http://api:8080/health?a=b" || len(s.Keep) != 2 {
		t.Fatalf("%+v", s)
	}
}

// A mistake names its setting and never repeats what was typed: it may be a
// password.
func TestLoadRefuses(t *testing.T) {
	for name, vars := range map[string]map[string]string{
		"TRACOVA_URL":      {"TRACOVA_URL": "hunter2"},
		"TRACOVA_KEY":      {"TRACOVA_KEY": ""},
		"TRACOVA_KEY_FILE": {"TRACOVA_KEY_FILE": "/missing"},
		"POSTGRES_URL":     {"POSTGRES_URL": "postgres://u:hunter2#x@db"},
		"REDIS_URL":        {"REDIS_URL": "http://:hunter2@cache"},
		"KAFKA_BROKERS":    {"KAFKA_BROKERS": "u:hunter2@k1"},
		"KAFKA_MECHANISM":  {"KAFKA_BROKERS": "k:9092", "KAFKA_MECHANISM": "hunter2"},
		"HEALTH_CHECKS":    {"HEALTH_CHECKS": "http://u:hunter2@api"},
		"SCRAPE_TARGETS":   {"SCRAPE_TARGETS": "a=http://hunter2"},
		"SCRAPE_KEEP":      {"SCRAPE_KEEP": "a|b"},
	} {
		_, err := load(fake(with(vars), nil))
		if err == nil || !strings.Contains(err.Error(), name) || strings.Contains(err.Error(), "hunter2") {
			t.Errorf("%s: %v", name, err)
		}
	}
	if _, err := load(fake(with(map[string]string{"HEALTH_CHECKS": "a=http://x,a=http://y"}), nil)); err == nil {
		t.Error("two checks of one name")
	}
}
