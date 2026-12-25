//go:build docker

package test

import (
	"strconv"
	"strings"
	"testing"
	"time"

	"go.opentelemetry.io/collector/pdata/plog/plogotlp"
)

// said is one log entry.
type said struct {
	body, level, trace string
	at                 time.Time
	attrs, resource    map[string]any
}

// entries keeps the logs of a request. The caller holds the lock.
func (s *sink) entries(b []byte) {
	req := plogotlp.NewExportRequest()
	if err := req.UnmarshalProto(b); err != nil {
		s.bad = append(s.bad, err.Error())
	}
	if s.logs == nil {
		s.logs = map[string][]said{}
	}
	for _, rl := range req.Logs().ResourceLogs().All() {
		service, _ := rl.Resource().Attributes().Get("service.name")
		for _, sl := range rl.ScopeLogs().All() {
			for _, l := range sl.LogRecords().All() {
				s.logs[service.Str()] = append(s.logs[service.Str()], said{l.Body().Str(), l.SeverityNumber().String(), l.TraceID().String(),
					l.Timestamp().AsTime(), l.Attributes().AsRaw(), rl.Resource().Attributes().AsRaw()})
			}
		}
	}
}

// from are a service's entries whose text starts with start.
func (s *sink) from(service, start string) (out []said) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, e := range s.logs[service] {
		if strings.HasPrefix(e.body, start) {
			out = append(out, e)
		}
	}
	return out
}

// checkLogs: whatever Docker's format, with level and trace, and nothing that
// was not asked for or was written before the agent came.
func checkLogs(t *testing.T, got *sink, began time.Time) {
	t.Helper()
	eventually(t, "logs of two containers", 30*time.Second, func() bool {
		return len(got.from("talker", "json ")) > 2 && len(got.from("talker", "java")) > 2 && len(got.from("terminal", "WARN on a terminal")) > 0
	})
	if t.Failed() {
		return
	}
	e := got.from("talker", "json ")[0]
	if e.level != "Error" || e.trace != "4bf92f3577b34da6a3ce929d0e0e4736" || e.attrs["order"] == nil || e.at.Before(began) ||
		e.resource["host.name"] != "test-server" || e.resource["container.name"] != "tracova-agent-test-talker-1" || e.resource["deployment.environment.name"] != "production" {
		t.Errorf("a JSON line: %+v, the agent began at %s", e, began)
	}
	if e = got.from("talker", "java")[0]; !strings.HasSuffix(e.body, "\n\tat a.B(B.java:1)\nCaused by: y") || e.attrs["log.iostream"] != "stderr" {
		t.Errorf("a stack trace: %+v", e)
	}
	if e = got.from("terminal", "WARN")[0]; e.level != "Warn" {
		t.Errorf("a terminal's line: %+v", e)
	}
	eventually(t, "how much was left out", 90*time.Second, func() bool { return len(got.from("loud", "Tracova agent: ")) > 0 })
	if n := len(got.from("loud", "")); n > 402 { // of two minutes at most
		t.Errorf("%d entries of a loud container", n)
	}
	for _, service := range []string{"agent", "quiet", "mute", "kafka"} {
		if n := len(got.from(service, "")); n > 0 {
			t.Errorf("%d entries of %s", n, service)
		}
	}
}

// checkOnce: the agent and a container started again at the time given. What
// is written after that comes, and nothing comes twice.
func checkOnce(t *testing.T, got *sink, restarted time.Time) {
	t.Helper()
	eventually(t, "logs after the restart", 30*time.Second, func() bool {
		all := got.from("talker", "json ")
		return len(all) > 0 && all[len(all)-1].at.After(restarted)
	})
	seen := map[time.Time]bool{}
	for _, e := range got.from("talker", "json ") {
		if seen[e.at] {
			t.Errorf("sent twice: %s of %s", e.body, e.at)
		}
		seen[e.at] = true
	}
}

// checkOutage: what was written while Tracova was away comes later, and not a
// line is missing.
func checkOutage(t *testing.T, got *sink) {
	t.Helper()
	got.mu.Lock()
	got.away = time.Now().Add(15 * time.Second)
	back := got.away
	got.mu.Unlock()
	eventually(t, "logs after Tracova was away", 60*time.Second, func() bool {
		all := got.from("talker", "json ")
		return len(all) > 0 && all[len(all)-1].at.After(back)
	})
	got.mu.Lock()
	if got.turned == 0 {
		t.Error("nothing was refused")
	}
	got.mu.Unlock()
	eventually(t, "every line, late or not", 30*time.Second, func() bool {
		there := map[int]bool{}
		low, high := 1<<30, 0
		for _, e := range got.from("talker", "json ") {
			n, _ := strconv.Atoi(strings.TrimPrefix(e.body, "json "))
			there[n], low, high = true, min(low, n), max(high, n)
		}
		return len(there) == high-low+1
	})
}
