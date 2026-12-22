// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"fmt"
	"log/slog"
	"net/http"
	"net/url"
	"os"
	"path"
	"strings"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracegrpc"
	"go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracehttp"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/sdk/resource"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	semconv "go.opentelemetry.io/otel/semconv/v1.43.0"
	"go.opentelemetry.io/otel/trace"
	"go.opentelemetry.io/otel/trace/noop"

	"go.graveland.dev/rafiki/pkg/telemetry"
	"go.graveland.dev/rafiki/pkg/version"
)

var propagator = propagation.TraceContext{}

// setupTracing builds a TracerProvider from rafikid.toml's [telemetry] section
// and the standard OTLP env vars. Unset → no-op provider, zero overhead:
// tracing is opt-in. The provider is injected (never installed globally) — the
// same contract embedded hosts get.
func setupTracing(ctx context.Context, cfg telemetry.Config, daemonID string) (trace.TracerProvider, func(), error) {
	enabled, protocol, endpoint, err := resolveOTLP(os.Getenv, cfg)
	if err != nil {
		return nil, nil, err
	}
	if !enabled {
		return noop.NewTracerProvider(), func() {}, nil
	}

	var exp sdktrace.SpanExporter
	switch protocol {
	case "grpc":
		var opts []otlptracegrpc.Option
		if endpoint != "" {
			opts = append(opts, otlptracegrpc.WithEndpointURL(endpoint))
		}
		exp, err = otlptracegrpc.New(ctx, opts...)
	case "http/protobuf":
		var opts []otlptracehttp.Option
		if endpoint != "" {
			opts = append(opts, otlptracehttp.WithEndpointURL(tracesEndpointURL(endpoint)))
		}
		exp, err = otlptracehttp.New(ctx, opts...)
	default:
		return nil, nil, fmt.Errorf("otlp protocol %q: want \"http/protobuf\" or \"grpc\"", protocol)
	}
	if err != nil {
		return nil, nil, fmt.Errorf("otlp exporter: %w", err)
	}

	attrs := []attribute.KeyValue{
		semconv.ServiceName("rafikid"),
		semconv.ServiceVersion(version.String()),
	}
	if daemonID != "" {
		attrs = append(attrs, semconv.ServiceInstanceID(daemonID))
	}
	res, err := resource.Merge(resource.Default(), resource.NewWithAttributes(semconv.SchemaURL, attrs...))
	if err != nil {
		return nil, nil, err
	}
	tp := sdktrace.NewTracerProvider(sdktrace.WithBatcher(exp), sdktrace.WithResource(res))
	slog.Info("otlp tracing enabled", "protocol", protocol)
	return tp, func() {
		shutCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = tp.Shutdown(shutCtx)
	}, nil
}

// tracesEndpointURL turns the [telemetry] endpoint into the URL the HTTP
// exporter posts to. The config documents the endpoint as a base URL and
// appends the per-signal path itself. otlptracehttp.WithEndpointURL no longer
// does that: since v1.44 a URL with no path targets "/" rather than
// /v1/traces, so an endpoint of http://tempo:4318 exported to the root and
// Tempo answered 404. Append the path here so the config contract does not
// depend on the SDK's reading of the spec.
func tracesEndpointURL(endpoint string) string {
	u, err := url.Parse(endpoint)
	if err != nil || u.Scheme == "" || u.Host == "" {
		// Malformed: hand it to the exporter unchanged so it reports the error.
		return endpoint
	}
	u.Path = strings.TrimSuffix(u.Path, "/")
	if !strings.HasSuffix(u.Path, "/v1/traces") {
		u.Path = path.Join(u.Path, "/v1/traces")
	}
	return u.String()
}

// resolveOTLP decides whether tracing is on, and how to reach the collector.
//
// Precedence, first non-empty wins: for the protocol,
// OTEL_EXPORTER_OTLP_TRACES_PROTOCOL > OTEL_EXPORTER_OTLP_PROTOCOL >
// [telemetry] protocol > "http/protobuf". For the endpoint, either env var
// (TRACES first) beats the config file; when an env var names it, the endpoint
// is returned EMPTY so the exporter reads the environment itself.
func resolveOTLP(getenv func(string) string, cfg telemetry.Config) (enabled bool, protocol, endpoint string, err error) {
	envEndpoint := getenv("OTEL_EXPORTER_OTLP_ENDPOINT") != "" ||
		getenv("OTEL_EXPORTER_OTLP_TRACES_ENDPOINT") != ""
	enabled = envEndpoint || cfg.Endpoint != ""
	if !envEndpoint {
		endpoint = cfg.Endpoint
	}

	protocol = firstNonEmpty(
		getenv("OTEL_EXPORTER_OTLP_TRACES_PROTOCOL"),
		getenv("OTEL_EXPORTER_OTLP_PROTOCOL"),
		cfg.Protocol,
		"http/protobuf",
	)
	switch protocol {
	case "http/protobuf", "grpc":
		return enabled, protocol, endpoint, nil
	default:
		return false, "", "", fmt.Errorf("otlp protocol %q: want \"http/protobuf\" or \"grpc\"", protocol)
	}
}

func firstNonEmpty(values ...string) string {
	for _, v := range values {
		if v != "" {
			return v
		}
	}
	return ""
}

// traceMiddleware honors an inbound W3C traceparent (sentinel and sc emit
// trace context) by extracting it onto the request context, where the proxy
// faces' spans pick it up; absent, spans start a new root.
func traceMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ctx := propagator.Extract(r.Context(), propagation.HeaderCarrier(r.Header))
		next.ServeHTTP(w, r.WithContext(ctx))
	})
}
