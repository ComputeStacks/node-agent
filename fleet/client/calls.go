package client

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/url"
	"path"
	"strconv"
	"strings"
	"sync"
	"time"

	fleetv1 "cs-agent/proto/fleet/v1"
)

// allowedCalls are the admin routes the controller may reach over Calls,
// as net/http method+path patterns. Everything else is refused with 403.
var allowedCalls = []string{
	"PUT /v1/admin/tenants/{project_id}",
	"DELETE /v1/admin/tenants/{project_id}",
	"PUT /v1/admin/projects/{project_id}/managed/{path...}",
	"GET /v1/admin/projects/{project_id}/db/{path...}", // controller Agent::Client#get_db / #all_db
	"POST /v1/admin/tasks",
	"PUT /v1/admin/nodes/{host}/firewall_rules",
	"DELETE /v1/admin/nodes/{host}/firewall_rules",
	"PUT /v1/admin/projects/{project_id}/volumes/{name}",
	"DELETE /v1/admin/projects/{project_id}/volumes/{name}",
	"GET /v1/admin/maintenance",
	"PUT /v1/admin/maintenance",
	"DELETE /v1/admin/maintenance",
	"GET /v1/admin/store-backup",
}

// allowList matches a request against allowedCalls with the same router the
// admin handler uses, so the two cannot disagree on what a path means.
type allowList struct {
	mux      *http.ServeMux
	patterns map[string]bool
}

func newAllowList() *allowList {
	a := &allowList{mux: http.NewServeMux(), patterns: map[string]bool{}}
	for _, p := range allowedCalls {
		a.mux.Handle(p, http.NotFoundHandler())
		a.patterns[p] = true
	}
	return a
}

func (a *allowList) allows(r *http.Request) bool {
	if r.Method == http.MethodHead {
		return false // GET patterns also match HEAD
	}
	_, pattern := a.mux.Handler(r)
	return a.patterns[pattern]
}

// callsOnce runs one Calls stream until it fails or ctx ends, serving up to
// callWorkers requests at once; responses go back in completion order. The
// stream's peer was verified as the fleet gateway when the connection was
// dialed (identity.Dial), so requests on it carry the controller's authority.
func (c *Client) callsOnce(ctx context.Context, fc fleetv1.FleetClient) (time.Time, error) {
	sctx, cancel := context.WithCancel(ctx)
	defer cancel()
	stream, err := fc.Calls(sctx)
	if err != nil {
		return time.Time{}, err
	}
	established := time.Now()

	var (
		sendMu sync.Mutex
		wg     sync.WaitGroup
		sem    = make(chan struct{}, callWorkers)
	)
	defer wg.Wait()
	for {
		req, err := stream.Recv()
		if err != nil {
			return established, err
		}
		select {
		case sem <- struct{}{}:
		case <-sctx.Done():
			return established, sctx.Err()
		}
		wg.Add(1)
		go func() {
			defer wg.Done()
			defer func() { <-sem }()
			// Served under the run context, not the stream's: a dropped stream
			// must not abort a store write half way.
			resp := c.serveCall(ctx, req)
			sendMu.Lock()
			err := stream.Send(resp)
			sendMu.Unlock()
			if err != nil {
				c.log.Warn("fleet call response not delivered", "corr_id", req.GetCorrId(), "error", err)
			}
		}()
	}
}

// serveCall turns req into an in-process HTTP request against the admin
// handler, behind the allow-list.
func (c *Client) serveCall(ctx context.Context, req *fleetv1.CallRequest) *fleetv1.CallResponse {
	method := strings.ToUpper(req.GetMethod())
	u, err := url.ParseRequestURI(req.GetPath())
	if err != nil || u.RawQuery != "" || u.Host != "" || u.Path == "" || path.Clean(u.Path) != u.Path {
		return callError(req, http.StatusForbidden, "route not allowed")
	}
	u.RawQuery = req.GetRawQuery()

	timeout := c.t.CallTimeout
	if ms := req.GetDeadlineUnixMs(); ms > 0 {
		timeout = time.Until(time.UnixMilli(ms))
		if timeout <= 0 {
			return callError(req, http.StatusGatewayTimeout, "deadline exceeded")
		}
	}
	hctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	r, err := http.NewRequestWithContext(hctx, method, u.String(), bytes.NewReader(req.GetBody()))
	if err != nil {
		return callError(req, http.StatusBadRequest, "bad request")
	}
	for k, v := range req.GetHeaders() {
		r.Header.Set(k, v)
	}
	r.Header.Del("Authorization")
	r.Host = "fleet"
	r.RemoteAddr = "fleet-gateway"
	r.RequestURI = u.RequestURI()

	if !c.allow.allows(r) {
		c.log.Warn("fleet call refused", "method", method, "path", u.Path)
		return callError(req, http.StatusForbidden, "route not allowed")
	}

	rec := newRecorder()
	c.d.Admin.ServeHTTP(rec, r)
	return &fleetv1.CallResponse{
		CorrId:  req.GetCorrId(),
		Status:  int32(rec.status()),
		Headers: rec.flatHeaders(),
		Body:    rec.body.Bytes(),
	}
}

func callError(req *fleetv1.CallRequest, status int, msg string) *fleetv1.CallResponse {
	body, _ := json.Marshal(map[string]string{"error": msg})
	return &fleetv1.CallResponse{
		CorrId:  req.GetCorrId(),
		Status:  int32(status),
		Headers: map[string]string{"Content-Type": "application/json"},
		Body:    append(body, '\n'),
	}
}

// recorder is a minimal in-memory http.ResponseWriter.
type recorder struct {
	header http.Header
	code   int
	body   bytes.Buffer
}

func newRecorder() *recorder { return &recorder{header: http.Header{}} }

func (r *recorder) Header() http.Header { return r.header }

func (r *recorder) WriteHeader(code int) {
	if r.code == 0 {
		r.code = code
	}
}

func (r *recorder) Write(b []byte) (int, error) {
	if r.code == 0 {
		r.code = http.StatusOK
	}
	return r.body.Write(b)
}

func (r *recorder) status() int {
	if r.code == 0 {
		return http.StatusOK
	}
	return r.code
}

// flatHeaders keeps the first value of each response header, and supplies
// Content-Type and Content-Length as net/http would.
func (r *recorder) flatHeaders() map[string]string {
	h := make(map[string]string, len(r.header)+1)
	for k, v := range r.header {
		if len(v) > 0 {
			h[k] = v[0]
		}
	}
	if _, ok := h["Content-Type"]; !ok && r.body.Len() > 0 {
		h["Content-Type"] = http.DetectContentType(r.body.Bytes())
	}
	h["Content-Length"] = strconv.Itoa(r.body.Len())
	return h
}
