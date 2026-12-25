package main

import (
	"context"
	"encoding/binary"
	"fmt"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"go.opentelemetry.io/collector/component"
	"go.opentelemetry.io/collector/component/componenttest"
	"go.opentelemetry.io/collector/consumer/consumertest"
	"go.opentelemetry.io/collector/pdata/plog"
	"go.opentelemetry.io/collector/receiver"
	"go.uber.org/zap"
)

// frame is a message as Docker sends it.
func frame(stream byte, at time.Time, text string) string {
	body := at.UTC().Format("2006-01-02T15:04:05.000000000Z07:00") + " " + text
	head := make([]byte, 8)
	head[0] = stream
	binary.BigEndian.PutUint32(head[4:], uint32(len(body)))
	return string(head) + body
}

func TestReadLog(t *testing.T) {
	at := time.Date(2026, 12, 25, 9, 0, 0, 5, time.UTC)
	read := func(raw string, tty bool) (out []string, err error) {
		err = readLog(strings.NewReader(raw), tty, func(e entry) error {
			if !e.at.Equal(at) {
				t.Errorf("at %s", e.at)
			}
			out = append(out, fmt.Sprintf("%v:%s", e.stderr, e.text))
			return nil
		})
		return out, err
	}
	// A long line comes in parts, with another stream's line between them.
	out, err := read(frame(1, at, "one\n")+frame(1, at, "lo")+frame(2, at, "err\r\n")+frame(1, at, "ng\n"), false)
	if err != nil || strings.Join(out, "|") != "false:one|true:err|false:long" {
		t.Errorf("%q %v", out, err)
	}
	out, err = read(frame(1, at, strings.Repeat("x", 3*maxEntryBytes)+"\n")+frame(1, at, "next\n"), false)
	if err != nil || len(out) != 2 || len(out[0]) > maxEntryBytes+10 || out[1] != "false:next" {
		t.Errorf("a huge line: %d entries, %v", len(out), err)
	}
	stamp := at.Format(time.RFC3339Nano)
	if out, err = read(stamp+" with a terminal\r\n"+stamp+" two\r\n", true); err != nil || strings.Join(out, "|") != "false:with a terminal|false:two" {
		t.Errorf("%q %v", out, err)
	}
	if _, err = read(frame(1, at, "cut off\n")[:20], false); err == nil {
		t.Error("half a message is no end")
	}
	if _, err = read("plain text that is no frame", false); err == nil {
		t.Error("another format is taken for Docker's")
	}
}

// fakeDocker has containers whose logs are what a test says.
type fakeDocker struct {
	mu    sync.Mutex
	list  string
	logs  map[string]func(since string, w http.ResponseWriter, r *http.Request)
	asked map[string][]string // since, by container
}

func (d *fakeDocker) set(list string) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.list = list
}

func (d *fakeDocker) times(id string) int {
	d.mu.Lock()
	defer d.mu.Unlock()
	return len(d.asked[id])
}

func (d *fakeDocker) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	id := strings.Split(r.URL.Path, "/")[2]
	switch {
	case r.URL.Path == "/containers/json":
		d.mu.Lock()
		defer d.mu.Unlock()
		_, _ = w.Write([]byte(d.list))
	case strings.HasSuffix(r.URL.Path, "/logs"):
		d.mu.Lock()
		d.asked[id] = append(d.asked[id], r.URL.Query().Get("since"))
		h := d.logs[id]
		d.mu.Unlock()
		h(r.URL.Query().Get("since"), w, r)
	default:
		_, _ = w.Write([]byte(`{"Config":{"Tty":false}}`))
	}
}

func startLogs(t *testing.T, d *fakeDocker, cfg logConfig, next *consumertest.LogsSink) receiver.Logs {
	t.Helper()
	srv := httptest.NewServer(d)
	t.Cleanup(srv.Close)
	cfg.Endpoint = strings.Replace(srv.URL, "http://", "tcp://", 1)
	f := newLogFactory()
	set := receiver.Settings{ID: component.MustNewID("container_logs"), TelemetrySettings: componenttest.NewNopTelemetrySettings()}
	set.Logger = zap.NewNop()
	r, err := f.CreateLogs(t.Context(), set, &cfg, next)
	if err != nil {
		t.Fatal(err)
	}
	if err := r.Start(t.Context(), componenttest.NewNopHost()); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = r.Shutdown(context.Background()) })
	return r
}

func said(sink *consumertest.LogsSink) (out []string) {
	for _, l := range sink.AllLogs() {
		for _, rl := range l.ResourceLogs().All() {
			service, _ := rl.Resource().Attributes().Get("service.name")
			name, _ := rl.Resource().Attributes().Get("container.name")
			for _, rec := range rl.ScopeLogs().At(0).LogRecords().All() {
				out = append(out, service.Str()+"/"+name.Str()+": "+rec.Body().Str())
			}
		}
	}
	slices.Sort(out)
	return out
}

func wait(t *testing.T, what string, ok func() bool) {
	t.Helper()
	for end := time.Now().Add(12 * time.Second); time.Now().Before(end); time.Sleep(20 * time.Millisecond) {
		if ok() {
			return
		}
	}
	t.Fatalf("not in time: %s", what)
}

func TestFollowsContainers(t *testing.T) {
	const self = "aaaaaaaaaaaaffff"
	item := func(id, name, state, service string) string {
		return fmt.Sprintf(`{"Id":%q,"Names":["/other/link","/%s"],"State":%q,"Labels":{"com.docker.compose.service":%q}}`, id, name, state, service)
	}
	begin := time.Now()
	var first time.Time
	d := &fakeDocker{asked: map[string][]string{}, logs: map[string]func(string, http.ResponseWriter, *http.Request){}}
	hold := func(w http.ResponseWriter, r *http.Request) { w.(http.Flusher).Flush(); <-r.Context().Done() }
	broken := false
	d.logs["api1"] = func(since string, w http.ResponseWriter, r *http.Request) {
		if !broken { // two lines, then the connection breaks
			broken = true
			first = time.Now().Add(time.Millisecond)
			_, _ = w.Write([]byte(frame(1, first, "one\n") + frame(2, first.Add(1), "two\n") + "\x01\x00"))
			return
		}
		if want := fmt.Sprintf("%d.%09d", first.Add(2).Unix(), first.Add(2).Nanosecond()); since != want {
			t.Errorf("goes on at %s, want %s", since, want)
		}
		_, _ = w.Write([]byte(frame(1, first.Add(time.Second), "three\n")))
		hold(w, r)
	}
	d.logs["none"] = func(_ string, w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusNotImplemented)
		_, _ = w.Write([]byte(`{"message":"configured logging driver does not support reading"}`))
	}
	d.logs["job9"] = func(_ string, w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte(frame(1, time.Now(), "done quickly\n")))
	}
	for _, id := range []string{self, "skip", "old1"} {
		d.logs[id] = func(string, http.ResponseWriter, *http.Request) { t.Errorf("%s is read", id) }
	}
	base := []string{item("api1", "shop-api-1", "running", "api"), item(self, "agent", "running", ""), item("skip", "noisy-7", "running", ""),
		item("none", "mute", "running", ""), item("old1", "old", "exited", "")}
	d.set("[" + strings.Join(base, ",") + "]")

	sink := new(consumertest.LogsSink)
	startLogs(t, d, logConfig{Self: []string{self[:12]}, Skip: []string{"noisy-*"}, Limit: 100}, sink)
	wait(t, "the first lines", func() bool { return len(said(sink)) >= 2 })
	// One that came and went between two looks is still read.
	d.set("[" + strings.Join(append(base, item("job9", "job", "exited", "")), ",") + "]")
	want := "api/shop-api-1: one|api/shop-api-1: three|api/shop-api-1: two|job/job: done quickly"
	wait(t, "all lines once: "+strings.Join(said(sink), "|"), func() bool { return strings.Join(said(sink), "|") == want })
	time.Sleep(logPoll + 200*time.Millisecond)
	if got := strings.Join(said(sink), "|"); got != want {
		t.Errorf("sent again: %s", got)
	}
	if n := d.times("none"); n != 1 {
		t.Errorf("a log that can't be read was asked for %d times", n)
	}
	if n := d.times("job9"); n != 1 {
		t.Errorf("a finished container was read %d times", n)
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	if s := d.asked["none"][0]; !strings.HasPrefix(s, fmt.Sprint(begin.Unix())) && !strings.HasPrefix(s, fmt.Sprint(begin.Unix()+1)) {
		t.Errorf("starts at %s, not with the agent", s)
	}
}

// refusing says no a few times, as when Tracova is away or memory is short.
type refusing struct {
	*consumertest.LogsSink
	left int
}

func (r *refusing) ConsumeLogs(ctx context.Context, l plog.Logs) error {
	if r.left > 0 {
		r.left--
		return fmt.Errorf("later")
	}
	return r.LogsSink.ConsumeLogs(ctx, l)
}

func TestSendWaitsLimitsAndMarks(t *testing.T) {
	next := &refusing{new(consumertest.LogsSink), 1}
	r := &logReceiver{next: next, log: zap.NewNop()}
	lines := make(chan entry, 10)
	at := time.Now().Truncate(time.Minute)
	for i := range 5 {
		lines <- entry{at: at.Add(time.Duration(i)), stderr: i == 0, text: fmt.Sprintf("line %d \xff", i)}
	}
	close(lines)
	limit := limiter{max: 3}
	last := r.send(t.Context(), container{ID: "0123456789abcdef"}, lines, &limit)
	if !last.Equal(at.Add(4)) {
		t.Errorf("last %s", last)
	}
	got := said(next.LogsSink)
	if len(got) != 4 || !strings.Contains(strings.Join(got, "|"), "0123456789ab/0123456789ab: Tracova agent: 2 more entries") || strings.Contains(strings.Join(got, ""), "\xff") {
		t.Errorf("%q", got)
	}
	// The container starts again within the minute: still over the limit.
	lines = make(chan entry, 1)
	lines <- entry{at: at.Add(time.Second), text: "again"}
	close(lines)
	r.send(t.Context(), container{ID: "0123456789abcdef"}, lines, &limit)
	if got = said(next.LogsSink); slices.ContainsFunc(got, func(s string) bool { return strings.Contains(s, "again") }) {
		t.Errorf("a restart gives a new limit: %q", got)
	}
}
