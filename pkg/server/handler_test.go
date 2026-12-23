package server

import (
	"net/http"
	"net/http/httptest"
	"strconv"
	"testing"

	"go.graveland.dev/rafiki/pkg/protocol"

	"github.com/multigres/testkit/assert"
)

func TestMountRegistersMCPUnderWrap(t *testing.T) {
	c := assert.NewAborting(t)
	ran := false
	h := Handler{
		MCPPath: "/mcp/",
		MCP: http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			ran = true
			w.WriteHeader(http.StatusOK)
		}),
	}
	mux := http.NewServeMux()
	h.Mount(mux, func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("X-Mount-Wrap", "applied")
			next.ServeHTTP(w, r)
		})
	})
	rec := httptest.NewRecorder()
	mux.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/mcp/", nil))
	c.True(ran, "marker handler never ran")
	c.Eq("applied", rec.Header().Get("X-Mount-Wrap"), "wrap did not run before the handler: sentinel header")
}

// The per-server MCP surface mounts at /mcp/s/ under the same wrap, and /mcp
// stays an exact match: a request to /mcp reaches only the agent-control
// handler.
func TestMountRegistersPerServerMCPUnderWrap(t *testing.T) {
	c := assert.NewAborting(t)
	var controlRan, serverRan bool
	h := Handler{
		MCPPath: "/mcp",
		MCP: http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			controlRan = true
			w.WriteHeader(http.StatusOK)
		}),
		MCPServersPath: "/mcp/s/",
		MCPServers: http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			serverRan = true
			w.WriteHeader(http.StatusOK)
		}),
	}
	mux := http.NewServeMux()
	h.Mount(mux, func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("X-Mount-Wrap", "applied")
			next.ServeHTTP(w, r)
		})
	})
	rec := httptest.NewRecorder()
	mux.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/mcp/s/a", nil))
	c.True(serverRan, "per-server handler never ran")
	c.False(controlRan, "/mcp handler ran for /mcp/s/a")
	c.Eq("applied", rec.Header().Get("X-Mount-Wrap"), "/mcp/s/ wrap")

	rec = httptest.NewRecorder()
	mux.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/mcp", nil))
	c.True(controlRan, "exact /mcp must stay on the agent-control handler")
	c.Eq("applied", rec.Header().Get("X-Mount-Wrap"), "/mcp wrap")
}

func TestMountSkipsMCPWhenUnset(t *testing.T) {
	cases := []struct {
		name, path string
		h          Handler
	}{
		{
			name: "server path with nil handler",
			path: "/mcp/s/a",
			h:    Handler{MCPServersPath: "/mcp/s/"},
		},
		{
			name: "server handler with empty path",
			path: "/mcp/s/a",
			h: Handler{
				MCPServers: http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}),
			},
		},
		{
			name: "path with nil handler",
			h:    Handler{MCPPath: "/mcp/"},
		},
		{
			name: "handler with empty path",
			h: Handler{
				MCP: http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}),
			},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			mux := http.NewServeMux()
			tc.h.Mount(mux, nil)
			path := tc.path
			if path == "" {
				path = "/mcp/"
			}
			rec := httptest.NewRecorder()
			mux.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, path, nil))
			assert.NewAborting(t).Eq(http.StatusNotFound, rec.Code, "want 404, got")
		})
	}
}

// TestMountLoginBypassesWrap pins the one unwrapped mount: Login answers
// callers with no credential — exactly the caller wrap's auth middleware
// 401s — while every other face (Control here) still goes through wrap.
func TestMountLoginBypassesWrap(t *testing.T) {
	c := assert.NewAborting(t)
	deny := func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusUnauthorized)
		})
	}
	h := Handler{
		ControlPath: "/control/",
		Control: http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusOK)
		}),
		LoginPath: "/rafiki.v1.Login/",
		Login: http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusOK)
		}),
	}
	mux := http.NewServeMux()
	h.Mount(mux, deny)

	rec := httptest.NewRecorder()
	loginReq := httptest.NewRequest(http.MethodPost, "/rafiki.v1.Login/BeginLogin", nil)
	// Login is epoch-gated by Mount itself (outside the caller's wrap), so a
	// current-wire caller with no credential still reaches it.
	loginReq.Header.Set(protocol.EpochHeader, strconv.Itoa(protocol.Epoch))
	mux.ServeHTTP(rec, loginReq)
	c.Eq(http.StatusOK, rec.Code, "Login must answer without a credential")

	rec = httptest.NewRecorder()
	mux.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/control/GetChild", nil))
	c.Eq(http.StatusUnauthorized, rec.Code, "Control must still sit behind wrap")
}
