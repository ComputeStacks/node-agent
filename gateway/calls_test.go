package gateway

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	fleetv1 "cs-agent/proto/fleet/v1"

	"google.golang.org/grpc"
)

// fakeCallsStream is the server side of a Calls stream whose agent end is
// a function answering each request.
type fakeCallsStream struct {
	grpc.ServerStream
	ctx  context.Context
	in   chan *fleetv1.CallResponse
	mu   sync.Mutex
	sent []*fleetv1.CallRequest
	h    func(*fleetv1.CallRequest) *fleetv1.CallResponse // nil result = never answer
}

func (f *fakeCallsStream) Context() context.Context { return f.ctx }

func (f *fakeCallsStream) Send(r *fleetv1.CallRequest) error {
	f.mu.Lock()
	f.sent = append(f.sent, r)
	f.mu.Unlock()
	go func() {
		if resp := f.h(r); resp != nil {
			resp.CorrId = r.CorrId
			select {
			case f.in <- resp:
			case <-f.ctx.Done():
			}
		}
	}()
	return nil
}

func (f *fakeCallsStream) Recv() (*fleetv1.CallResponse, error) {
	select {
	case r := <-f.in:
		return r, nil
	case <-f.ctx.Done():
		return nil, io.EOF
	}
}

// startCalls runs a Calls handler for node on a fake stream and waits until
// it is registered. Cancelling the returned func ends the stream.
func startCalls(t *testing.T, s *Server, node int64, h func(*fleetv1.CallRequest) *fleetv1.CallResponse) (*fakeCallsStream, func()) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.WithValue(context.Background(), nodeCtxKey{}, nodeIdent{id: node}))
	f := &fakeCallsStream{ctx: ctx, in: make(chan *fleetv1.CallResponse), h: h}
	done := make(chan struct{})
	go func() { defer close(done); _ = s.Calls(f) }()
	stop := func() { cancel(); <-done }
	t.Cleanup(stop)
	waitUntil(t, "calls registered", func() bool { return s.Registry.Connected(node, SessionCalls) })
	return f, stop
}

func waitUntil(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func apiServer() (*Server, http.Handler) {
	s := &Server{Registry: NewRegistry(), Log: discardLog()}
	return s, s.APIHandler()
}

func postCall(t *testing.T, h http.Handler, node string, body any) (int, map[string]any) {
	t.Helper()
	b, _ := json.Marshal(body)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest("POST", "/v1/nodes/"+node+"/call", bytes.NewReader(b)))
	var out map[string]any
	_ = json.Unmarshal(rec.Body.Bytes(), &out)
	return rec.Code, out
}

func TestRelayRoundTrip(t *testing.T) {
	s, h := apiServer()
	f, _ := startCalls(t, s, 7, func(r *fleetv1.CallRequest) *fleetv1.CallResponse {
		return &fleetv1.CallResponse{
			Status:  201,
			Headers: map[string]string{"Content-Type": "application/json"},
			Body:    append([]byte(`{"echo":`), append(r.Body, '}')...),
		}
	})
	code, out := postCall(t, h, "7", map[string]any{
		"method": "put", "path": "/v1/admin/managed/x", "query": "a=1&b=%20",
		"headers":    map[string]string{"content-type": "application/json", "Authorization": "Bearer old", "X-Trace": "t1"},
		"body_b64":   base64.StdEncoding.EncodeToString([]byte(`[1]`)),
		"timeout_ms": 5000,
	})
	if code != 200 {
		t.Fatalf("code %d %v", code, out)
	}
	if out["status"].(float64) != 201 {
		t.Fatalf("status %v", out["status"])
	}
	if ct := out["headers"].(map[string]any)["Content-Type"]; ct != "application/json" {
		t.Fatalf("content-type %v", ct)
	}
	body, _ := base64.StdEncoding.DecodeString(out["body_b64"].(string))
	if string(body) != `{"echo":[1]}` {
		t.Fatalf("body %s", body)
	}
	f.mu.Lock()
	r := f.sent[0]
	f.mu.Unlock()
	if r.Method != "PUT" || r.Path != "/v1/admin/managed/x" || r.RawQuery != "a=1&b=%20" || r.CorrId == "" {
		t.Fatalf("request %+v", r)
	}
	if _, ok := r.Headers["Authorization"]; ok {
		t.Fatal("Authorization forwarded")
	}
	if r.Headers["Content-Type"] != "application/json" || r.Headers["X-Trace"] != "t1" {
		t.Fatalf("headers %v", r.Headers)
	}
	if d := time.Until(time.UnixMilli(r.DeadlineUnixMs)); d < 3*time.Second || d > 6*time.Second {
		t.Fatalf("deadline in %v", d)
	}
}

func TestRelayNotConnected(t *testing.T) {
	_, h := apiServer()
	code, out := postCall(t, h, "9", map[string]any{"method": "GET", "path": "/v1/admin/status"})
	if code != 503 || out["error"] != "not_connected" {
		t.Fatalf("%d %v", code, out)
	}
}

func TestRelayDeadline(t *testing.T) {
	s, h := apiServer()
	startCalls(t, s, 7, func(*fleetv1.CallRequest) *fleetv1.CallResponse { return nil })
	start := time.Now()
	code, out := postCall(t, h, "7", map[string]any{"method": "GET", "path": "/v1/admin/status", "timeout_ms": 100})
	if code != 504 || out["error"] != "deadline" {
		t.Fatalf("%d %v", code, out)
	}
	if time.Since(start) > 3*time.Second {
		t.Fatal("deadline not honored")
	}
}

func TestRelayStreamDropsMidCall(t *testing.T) {
	s, h := apiServer()
	_, stop := startCalls(t, s, 7, func(*fleetv1.CallRequest) *fleetv1.CallResponse { return nil })
	go func() { time.Sleep(100 * time.Millisecond); stop() }()
	code, out := postCall(t, h, "7", map[string]any{"method": "GET", "path": "/v1/admin/status", "timeout_ms": 5000})
	if code != 503 || out["error"] != "not_connected" {
		t.Fatalf("%d %v", code, out)
	}
}

func TestRelayBusy(t *testing.T) {
	s, _ := apiServer()
	release := make(chan struct{})
	startCalls(t, s, 7, func(*fleetv1.CallRequest) *fleetv1.CallResponse {
		<-release
		return &fleetv1.CallResponse{Status: 200}
	})
	var wg sync.WaitGroup
	for i := 0; i < MaxCallsInFlight; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, _ = s.Relay(context.Background(), 7, &fleetv1.CallRequest{Method: "GET", Path: "/v1/admin/x"}, 5*time.Second)
		}()
	}
	cs := s.live.callsFor(7)
	waitUntil(t, "slots full", func() bool { return len(cs.slots) == MaxCallsInFlight })
	if _, err := s.Relay(context.Background(), 7, &fleetv1.CallRequest{Method: "GET", Path: "/v1/admin/x"}, time.Second); err != ErrBusy {
		t.Fatalf("err %v, want busy", err)
	}
	close(release)
	wg.Wait()
}

func TestCallBadInput(t *testing.T) {
	_, h := apiServer()
	for name, body := range map[string]any{
		"path":    map[string]any{"method": "GET", "path": "/v1/changelog"},
		"query":   map[string]any{"method": "GET", "path": "/v1/admin/x?a=1"},
		"method":  map[string]any{"method": "TRACE", "path": "/v1/admin/x"},
		"base64":  map[string]any{"method": "POST", "path": "/v1/admin/x", "body_b64": "!!"},
		"timeout": map[string]any{"method": "GET", "path": "/v1/admin/x", "timeout_ms": -1},
	} {
		if code, _ := postCall(t, h, "7", body); code != 400 {
			t.Errorf("%s: code %d", name, code)
		}
	}
	if code, _ := postCall(t, h, "abc", map[string]any{"method": "GET", "path": "/v1/admin/x"}); code != 400 {
		t.Errorf("node id: code %d", code)
	}
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest("POST", "/v1/nodes/7/call", strings.NewReader("{")))
	if rec.Code != 400 {
		t.Errorf("bad json: %d", rec.Code)
	}
}

func TestCallTimeoutClamp(t *testing.T) {
	_, d, err := buildCallRequest(callRequestJSON{Method: "GET", Path: "/v1/admin/x", TimeoutMS: 600000})
	if err != nil || d != MaxCallTimeout {
		t.Fatalf("%v %v", d, err)
	}
	_, d, _ = buildCallRequest(callRequestJSON{Method: "GET", Path: "/v1/admin/x"})
	if d != DefaultCallTimeout {
		t.Fatalf("default %v", d)
	}
}

func TestStatusAndHealthz(t *testing.T) {
	s, h := apiServer()
	get := func(path string) (int, map[string]any) {
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, httptest.NewRequest("GET", path, nil))
		var out map[string]any
		_ = json.Unmarshal(rec.Body.Bytes(), &out)
		return rec.Code, out
	}
	if code, out := get("/healthz"); code != 200 || out["ok"] != true {
		t.Fatalf("healthz %d %v", code, out)
	}
	if _, out := get("/v1/nodes/7/status"); out["connect"] != false || out["calls"] != false {
		t.Fatalf("status %v", out)
	}
	startCalls(t, s, 7, func(*fleetv1.CallRequest) *fleetv1.CallResponse { return nil })
	if _, out := get("/v1/nodes/7/status"); out["connect"] != false || out["calls"] != true {
		t.Fatalf("status %v", out)
	}
	if code, _ := get("/v1/nodes/x/status"); code != 400 {
		t.Fatalf("bad node %d", code)
	}
}

func TestListenSocket(t *testing.T) {
	dir, err := os.MkdirTemp("", "gwsock") // short path: unix socket names are length-limited
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(dir)
	path := filepath.Join(dir, "gw.sock")
	// A stale socket left by a previous run.
	stale, err := net.Listen("unix", path)
	if err != nil {
		t.Fatal(err)
	}
	stale.(*net.UnixListener).SetUnlinkOnClose(false)
	stale.Close()

	_, h := apiServer()
	ss, err := ListenSocket(path, h, discardLog())
	if err != nil {
		t.Fatal(err)
	}
	go ss.Serve()
	defer ss.Shutdown(context.Background())
	fi, err := os.Stat(path)
	if err != nil || fi.Mode().Perm() != 0o660 {
		t.Fatalf("socket mode %v %v", fi.Mode(), err)
	}
	c := &http.Client{Transport: &http.Transport{DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
		return (&net.Dialer{}).DialContext(ctx, "unix", path)
	}}}
	resp, err := c.Get("http://gateway/healthz")
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != 200 {
		t.Fatalf("healthz %d", resp.StatusCode)
	}

	if _, err := ListenSocket(filepath.Join(dir, "missing", "gw.sock"), h, discardLog()); err == nil {
		t.Fatal("missing directory accepted")
	}
	regular := filepath.Join(dir, "file")
	os.WriteFile(regular, nil, 0o600)
	if _, err := ListenSocket(regular, h, discardLog()); err == nil {
		t.Fatal("regular file replaced")
	}
}
