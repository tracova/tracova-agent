package main

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/url"
	"time"
)

// awaitDocker gives Docker, or the proxy before it, time to come up. The
// Collector would stop altogether without it, and the server's own numbers
// with it.
func awaitDocker(ctx context.Context, host string, patience time.Duration) error {
	ctx, cancel := context.WithTimeout(ctx, patience)
	defer cancel()
	for {
		err := askDocker(ctx, host)
		if err == nil {
			return nil
		}
		select {
		case <-ctx.Done():
			return err
		case <-time.After(time.Second):
		}
	}
}

// dockerClient talks to the socket or address of DOCKER_HOST, whatever host
// the request names.
func dockerClient(host string) (*http.Client, error) {
	u, err := url.Parse(host)
	if err != nil {
		return nil, errors.New("DOCKER_HOST is not an address")
	}
	network, address := u.Scheme, u.Host
	switch u.Scheme {
	case "unix":
		address = u.Path
	case "http":
		network = "tcp"
	case "tcp":
	default:
		return nil, errors.New("DOCKER_HOST must start with unix:// or tcp://")
	}
	return &http.Client{Transport: &http.Transport{DisableKeepAlives: true, DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
		return (&net.Dialer{Timeout: 5 * time.Second}).DialContext(ctx, network, address)
	}}}, nil
}

// askDocker lists one container, as the receivers will.
func askDocker(ctx context.Context, host string) error {
	client, err := dockerClient(host)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://docker/containers/json?limit=1", nil)
	if err != nil {
		return err
	}
	resp, err := client.Do(req)
	if err != nil {
		if e := (*url.Error)(nil); errors.As(err, &e) {
			err = e.Err
		}
		return err
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("HTTP %d when listing containers", resp.StatusCode)
	}
	return nil
}
