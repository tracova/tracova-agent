package main

import (
	"fmt"
	"net"
	"net/url"
	"os"
	"regexp"
	"strconv"
	"strings"
	"time"
)

// Settings is what the environment asks for. Its strings may hold secrets:
// never print it.
type Settings struct {
	URL, Key, Environment, HostName string
	// Interval is once a minute: enough for an alert, and what the budget of
	// points counts with. Only tests change it (TRACOVA_AGENT_INTERVAL).
	Interval string

	HostRoot     string // where the server's / is mounted; empty when it is not
	DockerHost   string // empty when no socket is there
	DockerGone   string // why Docker does not answer
	Postgres     *url.URL
	Redis        *url.URL
	Kafka        *Kafka
	HealthChecks []Target
	Scrape       []Target
	Keep         []string // names of scraped metrics; a trailing * matches the rest
	Logs         *Logs    // nil unless LOGS=on
}

// Logs is whose logs are sent, and how many.
type Logs struct {
	Only, Skip []string // names of containers or services; a trailing * matches the rest
	PerMinute  int      // entries of one container
	Self       []string // the agent's own container
}

// Kafka is how to reach the brokers.
type Kafka struct {
	Brokers                       []string
	Username, Password, Mechanism string
	TLS                           bool
}

// Target is a name=address pair. The name becomes the service in Tracova.
type Target struct{ Name, Address string }

const (
	hostRoot     = "/host"
	dockerSocket = "/var/run/docker.sock"
	maxTargets   = 50
)

var (
	names   = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._-]{0,99}$`)
	metrics = regexp.MustCompile(`^[a-zA-Z_:][a-zA-Z0-9_:]*\*?$`)
	// What Docker allows, and a * at the end.
	containers = regexp.MustCompile(`^[a-zA-Z0-9][a-zA-Z0-9_.-]*\*?$`)
	ownID      = regexp.MustCompile(`/containers/([0-9a-f]{64})/`)
)

// env reads the environment and the disk; tests replace it.
type env struct {
	get    func(string) string
	read   func(string) ([]byte, error)
	exists func(string) bool
}

func system() env {
	return env{get: os.Getenv, read: os.ReadFile, exists: func(p string) bool { _, err := os.Stat(p); return err == nil }}
}

// secret is NAME, or the content of the file that NAME_FILE names.
func (e env) secret(name string) (string, error) {
	file := e.get(name + "_FILE")
	if file == "" {
		return strings.TrimSpace(e.get(name)), nil
	}
	b, err := e.read(file)
	if err != nil {
		return "", fmt.Errorf("%s_FILE can't be read: %w", name, err)
	}
	return strings.TrimSpace(string(b)), nil
}

// load reads and checks the settings. Errors name a setting, never its value:
// it may hold a password.
func load(e env) (*Settings, error) {
	s := &Settings{Environment: e.get("TRACOVA_ENVIRONMENT"), HostName: strings.TrimSpace(e.get("TRACOVA_HOST_NAME"))}
	if s.Environment == "" {
		s.Environment = "production"
	}
	s.Interval = "60s"
	if v := e.get("TRACOVA_AGENT_INTERVAL"); v != "" {
		if d, err := time.ParseDuration(v); err != nil || d < 5*time.Second || d > 5*time.Minute {
			return nil, fmt.Errorf("TRACOVA_AGENT_INTERVAL must be between 5s and 5m")
		}
		s.Interval = v
	}
	u, err := url.Parse(strings.TrimRight(strings.TrimSpace(e.get("TRACOVA_URL")), "/"))
	if err != nil || (u.Scheme != "https" && u.Scheme != "http") || u.Host == "" || u.User != nil || u.RawQuery != "" {
		return nil, fmt.Errorf("TRACOVA_URL must be Tracova's address, like https://api.tracova.example")
	}
	s.URL = u.String()
	if s.Key, err = e.secret("TRACOVA_KEY"); err != nil {
		return nil, err
	}
	if s.Key == "" {
		return nil, fmt.Errorf("TRACOVA_KEY is missing: use a public key of the project (your project → Settings)")
	}

	if e.exists(hostRoot + "/proc/stat") {
		s.HostRoot = hostRoot
	}
	if s.DockerHost = e.get("DOCKER_HOST"); s.DockerHost == "" && e.exists(dockerSocket) {
		s.DockerHost = "unix://" + dockerSocket
	}
	if s.HostName == "" {
		s.HostName = hostName(e, s)
	}
	if s.Postgres, err = e.address("POSTGRES_URL", "5432", "postgres", "postgresql"); err != nil {
		return nil, err
	}
	if s.Redis, err = e.address("REDIS_URL", "6379", "redis", "rediss"); err != nil {
		return nil, err
	}
	if s.Kafka, err = loadKafka(e); err != nil {
		return nil, err
	}
	if s.HealthChecks, err = targets("HEALTH_CHECKS", e.get("HEALTH_CHECKS"), checkURL); err != nil {
		return nil, err
	}
	if s.Scrape, err = targets("SCRAPE_TARGETS", e.get("SCRAPE_TARGETS"), checkHostPort); err != nil {
		return nil, err
	}
	for _, m := range list(e.get("SCRAPE_KEEP")) {
		if !metrics.MatchString(m) {
			return nil, fmt.Errorf("SCRAPE_KEEP: %q is not the name of a metric; one * at the end is allowed", m)
		}
		s.Keep = append(s.Keep, m)
	}
	if s.Logs, err = loadLogs(e); err != nil {
		return nil, err
	}
	return s, nil
}

// loadLogs is nil unless they are on: they use a quota up much faster than
// metrics, and may hold what an application should not have written.
func loadLogs(e env) (*Logs, error) {
	if !on(e.get("LOGS")) {
		return nil, nil
	}
	l := &Logs{Only: list(e.get("LOGS_ONLY")), Skip: list(e.get("LOGS_SKIP")), PerMinute: 300}
	for setting, names := range map[string][]string{"LOGS_ONLY": l.Only, "LOGS_SKIP": l.Skip} {
		for _, n := range names {
			if !containers.MatchString(n) {
				return nil, fmt.Errorf("%s: %q is not the name of a container; one * at the end is allowed", setting, n)
			}
		}
	}
	if v := e.get("LOGS_PER_MINUTE"); v != "" {
		n, err := strconv.Atoi(v)
		if err != nil || n < 1 || n > 100000 {
			return nil, fmt.Errorf("LOGS_PER_MINUTE must be a number from 1 to 100000")
		}
		l.PerMinute = n
	}
	// Its own log would feed itself. The file system names the container even
	// when it was given another host name.
	if b, err := e.read("/proc/self/mountinfo"); err == nil {
		if id := ownID.FindSubmatch(b); id != nil {
			l.Self = append(l.Self, string(id[1]))
		}
	}
	if h, _ := os.Hostname(); len(h) == 12 {
		l.Self = append(l.Self, h)
	}
	return l, nil
}

func (e env) address(name, port string, schemes ...string) (*url.URL, error) {
	raw, err := e.secret(name)
	if err != nil || raw == "" {
		return nil, err
	}
	u, err := url.Parse(raw)
	if err != nil || u.Hostname() == "" || (u.Scheme != schemes[0] && u.Scheme != schemes[1]) {
		return nil, fmt.Errorf("%s must look like %s://user:password@host:%s; escape special characters in the password", name, schemes[0], port)
	}
	if u.Port() == "" {
		u.Host = net.JoinHostPort(u.Hostname(), port)
	}
	return u, nil
}

func loadKafka(e env) (*Kafka, error) {
	k := &Kafka{Brokers: list(e.get("KAFKA_BROKERS")), Username: e.get("KAFKA_USERNAME"), Mechanism: strings.ToUpper(e.get("KAFKA_MECHANISM")),
		TLS: on(e.get("KAFKA_TLS"))}
	if len(k.Brokers) == 0 {
		return nil, nil
	}
	for _, b := range k.Brokers {
		if checkHostPort(b) != nil {
			return nil, fmt.Errorf("KAFKA_BROKERS must be a list of host:port")
		}
	}
	var err error
	if k.Password, err = e.secret("KAFKA_PASSWORD"); err != nil {
		return nil, err
	}
	if k.Mechanism == "" {
		k.Mechanism = "SCRAM-SHA-512"
	}
	if k.Mechanism != "PLAIN" && k.Mechanism != "SCRAM-SHA-256" && k.Mechanism != "SCRAM-SHA-512" {
		return nil, fmt.Errorf("KAFKA_MECHANISM must be PLAIN, SCRAM-SHA-256 or SCRAM-SHA-512")
	}
	return k, nil
}

func targets(setting, raw string, check func(string) error) ([]Target, error) {
	var out []Target
	seen := map[string]bool{}
	for i, item := range list(raw) {
		name, address, ok := strings.Cut(item, "=")
		name, address = strings.TrimSpace(name), strings.TrimSpace(address)
		if !ok || !names.MatchString(name) || check(address) != nil {
			return nil, fmt.Errorf("%s: entry %d must be name=address, the name of letters, digits, dots and dashes", setting, i+1)
		}
		if seen[name] {
			return nil, fmt.Errorf("%s: %q is there twice", setting, name)
		}
		seen[name] = true
		out = append(out, Target{name, address})
	}
	if len(out) > maxTargets {
		return nil, fmt.Errorf("%s: at most %d entries", setting, maxTargets)
	}
	return out, nil
}

func checkURL(s string) error {
	u, err := url.Parse(s)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
		return fmt.Errorf("not a web address")
	}
	return nil
}

func checkHostPort(s string) error {
	h, p, err := net.SplitHostPort(s)
	if err != nil || h == "" || p == "" || strings.ContainsAny(s, "/@ ") {
		return fmt.Errorf("not host:port")
	}
	return nil
}

func list(raw string) []string {
	return strings.FieldsFunc(raw, func(r rune) bool { return r == ',' || r == '\n' || r == ' ' || r == '\t' })
}

func on(s string) bool {
	switch strings.ToLower(s) {
	case "on", "true", "1", "yes":
		return true
	}
	return false
}

// hostName is the server's own name; in a container os.Hostname is the
// container's id.
func hostName(e env, s *Settings) string {
	if b, err := e.read(hostRoot + "/etc/hostname"); s.HostRoot != "" && err == nil {
		if n := strings.TrimSpace(string(b)); n != "" {
			return n
		}
	}
	n, _ := os.Hostname()
	return n
}
