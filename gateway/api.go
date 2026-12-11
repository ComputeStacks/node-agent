package gateway

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	fleetv1 "cs-agent/proto/fleet/v1"
)

// Relay timeouts for the socket API.
const (
	DefaultCallTimeout = 10 * time.Second
	MaxCallTimeout     = 60 * time.Second
)

// maxCallRequestBytes bounds the JSON body of a call request: base64 of a
// body up to the admin API's 10 MiB limit, plus headers.
const maxCallRequestBytes = 15 << 20

var allowedMethods = map[string]bool{
	http.MethodGet: true, http.MethodPost: true, http.MethodPut: true,
	http.MethodPatch: true, http.MethodDelete: true,
}

type callRequestJSON struct {
	Method    string            `json:"method"`
	Path      string            `json:"path"`
	Query     string            `json:"query"`
	Headers   map[string]string `json:"headers"`
	BodyB64   string            `json:"body_b64"`
	TimeoutMS int64             `json:"timeout_ms"`
}

type callResponseJSON struct {
	Status  int32             `json:"status"`
	Headers map[string]string `json:"headers"`
	BodyB64 string            `json:"body_b64"`
}

// APIHandler is the internal HTTP API served on the gateway's unix socket.
// It has no authentication of its own: access is the socket's permissions.
func (s *Server) APIHandler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, http.StatusOK, map[string]bool{"ok": true})
	})
	mux.HandleFunc("POST /v1/nodes/{node_id}/call", s.handleCall)
	mux.HandleFunc("GET /v1/nodes/{node_id}/status", s.handleStatus)
	return mux
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}

func writeErr(w http.ResponseWriter, code int, msg string) {
	writeJSON(w, code, map[string]string{"error": msg})
}

func pathNode(r *http.Request) (int64, bool) {
	id, err := strconv.ParseInt(r.PathValue("node_id"), 10, 64)
	return id, err == nil && id > 0
}

func (s *Server) handleStatus(w http.ResponseWriter, r *http.Request) {
	node, ok := pathNode(r)
	if !ok {
		writeErr(w, http.StatusBadRequest, "invalid node_id")
		return
	}
	writeJSON(w, http.StatusOK, map[string]bool{
		"connect": s.Registry.Connected(node, SessionConnect),
		"calls":   s.Registry.Connected(node, SessionCalls),
	})
}

func (s *Server) handleCall(w http.ResponseWriter, r *http.Request) {
	node, ok := pathNode(r)
	if !ok {
		writeErr(w, http.StatusBadRequest, "invalid node_id")
		return
	}
	var in callRequestJSON
	dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, maxCallRequestBytes))
	if err := dec.Decode(&in); err != nil {
		writeErr(w, http.StatusBadRequest, "invalid JSON body")
		return
	}
	req, timeout, err := buildCallRequest(in)
	if err != nil {
		writeErr(w, http.StatusBadRequest, err.Error())
		return
	}
	start := time.Now()
	resp, err := s.Relay(r.Context(), node, req, timeout)
	log := s.Log.With("node", node, "method", req.Method, "path", req.Path, "elapsed_ms", time.Since(start).Milliseconds())
	switch {
	case err == nil:
	case errors.Is(err, ErrNotConnected):
		log.Info("call: node not connected")
		writeErr(w, http.StatusServiceUnavailable, "not_connected")
		return
	case errors.Is(err, ErrBusy):
		log.Warn("call: too many in flight")
		writeErr(w, http.StatusServiceUnavailable, "busy")
		return
	case errors.Is(err, ErrDeadline):
		log.Warn("call: deadline exceeded")
		writeErr(w, http.StatusGatewayTimeout, "deadline")
		return
	default:
		log.Info("call: caller went away", "err", err)
		writeErr(w, http.StatusGatewayTimeout, "deadline")
		return
	}
	log.Debug("call relayed", "status", resp.GetStatus())
	out := callResponseJSON{
		Status:  resp.GetStatus(),
		Headers: resp.GetHeaders(),
		BodyB64: base64.StdEncoding.EncodeToString(resp.GetBody()),
	}
	if out.Headers == nil {
		out.Headers = map[string]string{}
	}
	writeJSON(w, http.StatusOK, out)
}

// buildCallRequest validates the socket request and converts it.
func buildCallRequest(in callRequestJSON) (*fleetv1.CallRequest, time.Duration, error) {
	method := strings.ToUpper(in.Method)
	if !allowedMethods[method] {
		return nil, 0, fmt.Errorf("method %q not allowed", in.Method)
	}
	if !strings.HasPrefix(in.Path, "/v1/admin/") || strings.ContainsAny(in.Path, "?#") {
		return nil, 0, errors.New("path must start with /v1/admin/ and carry no query")
	}
	if strings.HasPrefix(in.Query, "?") {
		in.Query = in.Query[1:]
	}
	body, err := base64.StdEncoding.DecodeString(in.BodyB64)
	if err != nil {
		return nil, 0, errors.New("body_b64 is not valid base64")
	}
	if in.TimeoutMS < 0 {
		return nil, 0, errors.New("timeout_ms must not be negative")
	}
	timeout := DefaultCallTimeout
	if in.TimeoutMS > 0 {
		timeout = min(time.Duration(in.TimeoutMS)*time.Millisecond, MaxCallTimeout)
	}
	headers := map[string]string{}
	for k, v := range in.Headers {
		ck := http.CanonicalHeaderKey(k)
		// The stream's mTLS authenticates the gateway to the agent; an
		// admin bearer from the old transport is never forwarded.
		if ck == "Authorization" || ck == "Proxy-Authorization" {
			continue
		}
		headers[ck] = v
	}
	return &fleetv1.CallRequest{
		Method:   method,
		Path:     in.Path,
		RawQuery: in.Query,
		Headers:  headers,
		Body:     body,
	}, timeout, nil
}

// SocketServer serves the API on a unix socket.
type SocketServer struct {
	srv *http.Server
	lis net.Listener
}

// ListenSocket opens the unix socket at path: its directory must exist, a
// stale socket file is removed, and the socket is made mode 0660.
func ListenSocket(path string, h http.Handler, log *slog.Logger) (*SocketServer, error) {
	dir := filepath.Dir(path)
	if fi, err := os.Stat(dir); err != nil || !fi.IsDir() {
		return nil, fmt.Errorf("socket directory %s: must exist", dir)
	}
	if fi, err := os.Lstat(path); err == nil {
		if fi.Mode()&os.ModeSocket == 0 {
			return nil, fmt.Errorf("%s exists and is not a socket", path)
		}
		if err := os.Remove(path); err != nil {
			return nil, fmt.Errorf("remove stale socket: %w", err)
		}
	}
	lis, err := net.Listen("unix", path)
	if err != nil {
		return nil, err
	}
	if err := os.Chmod(path, 0o660); err != nil {
		lis.Close()
		return nil, err
	}
	return &SocketServer{
		srv: &http.Server{
			Handler:           h,
			ReadHeaderTimeout: 10 * time.Second,
			ErrorLog:          slog.NewLogLogger(log.Handler(), slog.LevelWarn),
		},
		lis: lis,
	}, nil
}

// Serve serves until Shutdown; it returns nil after a Shutdown.
func (s *SocketServer) Serve() error {
	if err := s.srv.Serve(s.lis); !errors.Is(err, http.ErrServerClosed) {
		return err
	}
	return nil
}

// Shutdown stops accepting and waits for in-flight requests until ctx ends.
func (s *SocketServer) Shutdown(ctx context.Context) error { return s.srv.Shutdown(ctx) }

// Addr is the socket path.
func (s *SocketServer) Addr() string { return s.lis.Addr().String() }
