package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync"
	"time"

	"go.opentelemetry.io/collector/component"
	"go.opentelemetry.io/collector/consumer"
	"go.opentelemetry.io/collector/receiver"
	"go.uber.org/zap"
)

// The Collector reads log files, and only one of Docker's formats. This
// receiver asks Docker instead: whatever the format, with the containers'
// names, over the socket that the agent has anyway.

const (
	logPoll  = 3 * time.Second        // how often it looks for new containers
	logPause = 500 * time.Millisecond // after which an entry is complete
)

type logConfig struct {
	Endpoint string   `mapstructure:"endpoint"`
	Self     []string `mapstructure:"self"` // the agent's own ids or their start
	Only     []string `mapstructure:"only"` // containers or services; * at the end matches the rest
	Skip     []string `mapstructure:"skip"`
	Limit    int      `mapstructure:"per_minute"` // entries of one container
}

func newLogFactory() receiver.Factory {
	return receiver.NewFactory(component.MustNewType("container_logs"), func() component.Config { return &logConfig{} },
		receiver.WithLogs(func(_ context.Context, set receiver.Settings, cfg component.Config, next consumer.Logs) (receiver.Logs, error) {
			c := cfg.(*logConfig)
			client, err := dockerClient(c.Endpoint)
			if err != nil {
				return nil, err
			}
			return &logReceiver{cfg: *c, client: client, next: next, log: set.Logger, seen: map[string]*followed{}}, nil
		}, component.StabilityLevelAlpha))
}

type logReceiver struct {
	cfg    logConfig
	client *http.Client
	next   consumer.Logs
	log    *zap.Logger
	start  time.Time

	stopReading, stopSending context.CancelFunc
	wg                       sync.WaitGroup

	mu   sync.Mutex
	seen map[string]*followed // by container id
	gone bool                 // Docker does not answer
}

// followed is where the reading of a container stands.
type followed struct {
	since      time.Time // the next line is after this one
	following  bool
	finished   bool // it stopped, and everything was read
	unreadable bool // its log driver keeps nothing that could be read
	warned     bool
	limit      limiter // over restarts, or a container that crashes in a loop has none
}

type container struct {
	ID     string `json:"Id"`
	Names  []string
	State  string
	Labels map[string]string
}

func (c container) name() string {
	for _, n := range c.Names {
		if n = strings.TrimPrefix(n, "/"); !strings.Contains(n, "/") { // the others are links
			return n
		}
	}
	return c.ID[:min(12, len(c.ID))]
}

// service is what the container is called in Compose or Swarm, where its own
// name has a number or a random part.
func (c container) service() string {
	for _, l := range []string{"com.docker.compose.service", "com.docker.swarm.service.name"} {
		if s := c.Labels[l]; s != "" {
			return s
		}
	}
	return c.name()
}

func (r *logReceiver) Start(context.Context, component.Host) error {
	// Two contexts: at the end reading stops first, and what was read is sent.
	reading, stopReading := context.WithCancel(context.Background())
	sending, stopSending := context.WithCancel(context.Background())
	r.start, r.stopReading, r.stopSending = time.Now(), stopReading, stopSending
	r.wg.Go(func() {
		tick := time.NewTicker(logPoll)
		defer tick.Stop()
		for first := true; ; first = false {
			r.look(reading, sending, first)
			select {
			case <-reading.Done():
				return
			case <-tick.C:
			}
		}
	})
	return nil
}

func (r *logReceiver) Shutdown(context.Context) error {
	if r.stopReading == nil {
		return nil
	}
	r.stopReading()
	late := time.AfterFunc(3*time.Second, r.stopSending) // Docker waits 10
	r.wg.Wait()
	late.Stop()
	r.stopSending()
	return nil
}

// look starts to follow the containers that are not followed yet.
func (r *logReceiver) look(reading, sending context.Context, first bool) {
	var list []container
	err := r.get(reading, "/containers/json?all=1", &list)
	if reading.Err() != nil {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if (err != nil) != r.gone {
		if r.gone = err != nil; r.gone {
			r.log.Warn("Docker does not answer; logs go on when it does", zap.Error(err))
		} else {
			r.log.Warn("Docker answers again")
		}
	}
	if err != nil {
		return
	}
	there := make(map[string]bool, len(list))
	for _, c := range list {
		there[c.ID] = true
		if !r.wanted(c) {
			continue
		}
		f := r.seen[c.ID]
		if f == nil {
			f = &followed{since: r.start, limit: limiter{max: r.cfg.Limit}}
			r.seen[c.ID] = f
			// What had stopped before the agent came is not news.
			f.finished = first && c.State != "running"
		}
		switch c.State {
		case "running", "paused", "restarting":
			f.finished = false
		case "created":
			continue
		}
		if f.following || f.finished || f.unreadable {
			continue
		}
		f.following = true
		r.wg.Go(func() { r.follow(reading, sending, c, f) })
	}
	for id, f := range r.seen {
		if !there[id] && !f.following {
			delete(r.seen, id)
		}
	}
}

func (r *logReceiver) wanted(c container) bool {
	for _, id := range r.cfg.Self {
		if strings.HasPrefix(c.ID, id) {
			return false
		}
	}
	names := []string{c.name(), c.service()}
	return (len(r.cfg.Only) == 0 || matches(r.cfg.Only, names)) && !matches(r.cfg.Skip, names)
}

func matches(patterns, names []string) bool {
	for _, p := range patterns {
		start, open := strings.CutSuffix(p, "*")
		for _, n := range names {
			if n == p || (open && strings.HasPrefix(n, start)) {
				return true
			}
		}
	}
	return false
}

var (
	errUnreadable = errors.New("its log driver keeps nothing that Docker could read back")
	errRemoved    = errors.New("it was removed")
)

// follow reads one container until it stops, the connection breaks, or the
// agent ends.
func (r *logReceiver) follow(reading, sending context.Context, c container, f *followed) {
	since, err := r.read(reading, sending, c, f.since, &f.limit)
	r.mu.Lock()
	defer r.mu.Unlock()
	f.since, f.following = since, false
	if reading.Err() != nil {
		return
	}
	f.finished = err == nil // look decides otherwise when it still runs
	f.unreadable = errors.Is(err, errUnreadable)
	if err != nil && !f.warned && !errors.Is(err, io.ErrUnexpectedEOF) && !errors.Is(err, errRemoved) {
		f.warned = true
		r.log.Warn("the log of a container can't be read", zap.String("container", c.name()), zap.Error(err))
	}
}

// read returns the time of the last line it has passed on.
func (r *logReceiver) read(reading, sending context.Context, c container, since time.Time, limit *limiter) (time.Time, error) {
	var about struct{ Config struct{ Tty bool } } // the rest may hold secrets
	if err := r.get(reading, "/containers/"+c.ID+"/json", &about); err != nil {
		return since, err
	}
	from := since.Add(1) // Docker includes the moment itself
	path := fmt.Sprintf("/containers/%s/logs?follow=1&stdout=1&stderr=1&timestamps=1&since=%d.%09d", c.ID, from.Unix(), from.Nanosecond())
	body, err := r.open(reading, path)
	if err != nil {
		return since, err
	}
	defer func() { _ = body.Close() }()

	lines := make(chan entry, 256)
	var last time.Time
	var out sync.WaitGroup
	out.Go(func() { last = r.send(sending, c, lines, limit) })
	err = readLog(body, about.Config.Tty, func(e entry) error {
		if !e.at.After(since) {
			return nil
		}
		select {
		case lines <- e:
			return nil
		case <-reading.Done():
			return reading.Err()
		}
	})
	close(lines)
	out.Wait()
	if last.After(since) {
		since = last
	}
	return since, err
}

func (r *logReceiver) open(ctx context.Context, path string) (io.ReadCloser, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://docker"+path, nil)
	if err != nil {
		return nil, err
	}
	resp, err := r.client.Do(req)
	if err != nil {
		return nil, err
	}
	if resp.StatusCode == http.StatusOK {
		return resp.Body, nil
	}
	var said struct {
		Message string `json:"message"`
	}
	_ = json.NewDecoder(io.LimitReader(resp.Body, 4096)).Decode(&said)
	_ = resp.Body.Close()
	switch {
	case strings.Contains(said.Message, "does not support reading"):
		return nil, errUnreadable
	case resp.StatusCode == http.StatusNotFound:
		return nil, errRemoved
	}
	return nil, fmt.Errorf("HTTP %d %s", resp.StatusCode, said.Message)
}

func (r *logReceiver) get(ctx context.Context, path string, into any) error {
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	body, err := r.open(ctx, path)
	if err != nil {
		return err
	}
	defer func() { _ = body.Close() }()
	return json.NewDecoder(body).Decode(into)
}
