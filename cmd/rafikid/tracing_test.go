// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/multigres/testkit/assert"

	"go.graveland.dev/rafiki/pkg/telemetry"
)

func TestSetupTracingResolve(t *testing.T) {
	tests := []struct {
		name     string
		env      map[string]string
		cfg      telemetry.Config
		enabled  bool
		protocol string
		endpoint string
		err      string // empty means nil
	}{
		{
			name:     "nothing set is disabled",
			protocol: "http/protobuf",
		},
		{
			name:     "cfg endpoint enables http/protobuf",
			cfg:      telemetry.Config{Endpoint: "http://collector:4318"},
			enabled:  true,
			protocol: "http/protobuf",
			endpoint: "http://collector:4318",
		},
		{
			name: "env endpoint beats cfg endpoint",
			env:  map[string]string{"OTEL_EXPORTER_OTLP_ENDPOINT": "http://env:4318"},
			cfg:  telemetry.Config{Endpoint: "http://collector:4318"},
			// The endpoint stays empty so the exporter reads the environment.
			enabled:  true,
			protocol: "http/protobuf",
		},
		{
			name:     "env protocol beats cfg protocol",
			env:      map[string]string{"OTEL_EXPORTER_OTLP_PROTOCOL": "grpc"},
			cfg:      telemetry.Config{Endpoint: "http://collector:4317", Protocol: "http/protobuf"},
			enabled:  true,
			protocol: "grpc",
			endpoint: "http://collector:4317",
		},
		{
			name: "traces protocol beats protocol",
			env: map[string]string{
				"OTEL_EXPORTER_OTLP_PROTOCOL":        "http/protobuf",
				"OTEL_EXPORTER_OTLP_TRACES_PROTOCOL": "grpc",
			},
			cfg:      telemetry.Config{Endpoint: "http://collector:4317"},
			enabled:  true,
			protocol: "grpc",
			endpoint: "http://collector:4317",
		},
		{
			name: "bad protocol errors",
			env:  map[string]string{"OTEL_EXPORTER_OTLP_ENDPOINT": "http://env:4318", "OTEL_EXPORTER_OTLP_PROTOCOL": "zipkin"},
			err:  `otlp protocol "zipkin"`,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			getenv := func(k string) string { return tc.env[k] }
			enabled, protocol, endpoint, err := resolveOTLP(getenv, tc.cfg)
			if tc.err != "" {
				if err == nil {
					t.Fatalf("resolveOTLP succeeded, want error containing %q", tc.err)
				}
				if !strings.Contains(err.Error(), tc.err) {
					t.Fatalf("error %q does not contain %q", err, tc.err)
				}
				return
			}
			if err != nil {
				t.Fatalf("resolveOTLP: %v", err)
			}
			c := assert.NewCollecting(t)
			c.Eq(tc.enabled, enabled, "enabled")
			c.Eq(tc.protocol, protocol, "protocol")
			c.Eq(tc.endpoint, endpoint, "endpoint")
		})
	}
}

// TestSetupTracingEnabledBuildsProvider pins that an endpoint actually yields a
// working provider. The resource merge used by setupTracing is schema-version
// sensitive: resource.Default() carries the SDK's semantic-convention URL, and
// merging attributes tagged with a different version fails with "conflicting
// Schema URL", which the daemon swallows as "tracing setup failed". A unit test
// that only exercised resolveOTLP could not see that.
func TestSetupTracingEnabledBuildsProvider(t *testing.T) {
	c := assert.NewCollecting(t)
	// The exporter is constructed, not dialled, so an unused local port is
	// enough to prove setup completes.
	tp, shutdown, err := setupTracing(context.Background(), telemetry.Config{Endpoint: "http://127.0.0.1:1"}, "test-daemon")
	c.NoError(err, "setupTracing with an endpoint")
	c.NotNil(tp, "provider")
	defer shutdown()
}

func TestTracesEndpointURL(t *testing.T) {
	tests := []struct {
		name, in, want string
	}{
		{"no path", "http://tempo.tempo.svc:4318", "http://tempo.tempo.svc:4318/v1/traces"},
		{"root path", "http://tempo.tempo.svc:4318/", "http://tempo.tempo.svc:4318/v1/traces"},
		{"base prefix", "http://collector:4318/prefix", "http://collector:4318/prefix/v1/traces"},
		{"full path already", "http://collector:4318/v1/traces", "http://collector:4318/v1/traces"},
		{"full path trailing slash", "http://collector:4318/v1/traces/", "http://collector:4318/v1/traces"},
		{"https", "https://collector", "https://collector/v1/traces"},
		{"malformed", "collector:4318", "collector:4318"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got := tracesEndpointURL(tc.in)
			if got != tc.want {
				t.Fatalf("tracesEndpointURL(%q) = %q, want %q", tc.in, got, tc.want)
			}
		})
	}
}

// TestSetupTracingConfigEndpointReachesTracesPath is the regression test for a
// [telemetry] endpoint with no path: otlptracehttp v1.44+ sends WithEndpointURL
// verbatim to "/", so the daemon's documented base-URL contract must append
// /v1/traces itself. A 404 from Tempo is what exposed the regression.
func TestSetupTracingConfigEndpointReachesTracesPath(t *testing.T) {
	var hits atomic.Int32
	var gotPath atomic.Value
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotPath.Store(r.URL.Path)
		if r.URL.Path != "/v1/traces" {
			http.NotFound(w, r)
			return
		}
		hits.Add(1)
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	ctx := context.Background()
	tp, shutdown, err := setupTracing(ctx, telemetry.Config{Endpoint: srv.URL, Protocol: "http/protobuf", Content: "off"}, "test-daemon")
	if err != nil {
		t.Fatalf("setupTracing: %v", err)
	}
	_, span := tp.Tracer("test").Start(ctx, "probe")
	span.End()
	shutdown()

	if hits.Load() == 0 {
		path, _ := gotPath.Load().(string)
		t.Fatalf("exporter sent no request to /v1/traces (saw path %q)", path)
	}
}
