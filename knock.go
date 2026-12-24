package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"
)

const otlpPath = "/api/v1/ingest/otlp"

var errRefused = errors.New("Tracova refused the key")

// knock sends an empty request, so that a wrong key or address is said at the
// start and not by an empty screen.
func knock(ctx context.Context, s *Settings) error {
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, s.URL+otlpPath+"/v1/metrics", strings.NewReader(`{"resourceMetrics":[]}`))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("x-tracova-key", s.Key)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		if e := (*url.Error)(nil); errors.As(err, &e) {
			err = e.Err
		}
		return err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode < 300 {
		return nil
	}
	var said struct{ Message string }
	b, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
	_ = json.Unmarshal(b, &said)
	if resp.StatusCode == http.StatusUnauthorized || resp.StatusCode == http.StatusForbidden {
		return fmt.Errorf("%w: %s", errRefused, said.Message)
	}
	if resp.StatusCode == http.StatusNotFound {
		return errors.New("no Tracova at TRACOVA_URL (HTTP 404)")
	}
	return fmt.Errorf("HTTP %d %s", resp.StatusCode, said.Message)
}
