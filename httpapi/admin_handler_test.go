package httpapi

import (
	"bytes"
	"net/http"
	"net/http/httptest"
	"testing"
)

func serveAdmin(h http.Handler, method, path string, body []byte) *httptest.ResponseRecorder {
	req := httptest.NewRequest(method, path, bytes.NewReader(body))
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	return rec
}

// AdminHandler serves the admin routes without a Bearer token.
func TestAdminHandler_NoBearerNeeded(t *testing.T) {
	e := newTestEnv(t)
	e.provisionTenant("proj-x", "tok-x", "active")
	h := e.srv.AdminHandler()

	blob := []byte(`{"a":1}`)
	if rec := serveAdmin(h, "PUT", "/v1/admin/projects/proj-x/managed/metadata", blob); rec.Code != http.StatusOK {
		t.Fatalf("managed PUT: %d %s", rec.Code, rec.Body.String())
	}
	resp := e.do("GET", "/v1/managed/metadata", "tok-x", nil)
	mustStatus(t, resp, http.StatusOK)
	if !bytes.Equal(readBody(t, resp), blob) {
		t.Fatal("managed blob mismatch")
	}
	if rec := serveAdmin(h, "GET", "/v1/admin/maintenance", nil); rec.Code != http.StatusOK {
		t.Fatalf("maintenance GET: %d", rec.Code)
	}
	mustStatus(t, e.do("PUT", "/v1/db/users", "tok-x", []byte("u")), http.StatusOK)
	if rec := serveAdmin(h, "GET", "/v1/admin/projects/proj-x/db/users", nil); rec.Code != http.StatusOK || rec.Body.String() != "u" {
		t.Fatalf("admin db GET: %d %s", rec.Code, rec.Body.String())
	}
}

// The changelog pull channel and customer routes are not on AdminHandler.
func TestAdminHandler_ExcludesChangelogAndCustomer(t *testing.T) {
	e := newTestEnv(t)
	h := e.srv.AdminHandler()
	for _, c := range []struct{ method, path string }{
		{"GET", "/v1/admin/changelog"},
		{"POST", "/v1/admin/changelog/ack"},
		{"GET", "/v1/db/x"},
		{"GET", "/v1/managed/metadata"},
		{"POST", "/v1/actions"},
	} {
		if rec := serveAdmin(h, c.method, c.path, nil); rec.Code != http.StatusNotFound && rec.Code != http.StatusMethodNotAllowed {
			t.Errorf("%s %s: got %d, want 404/405", c.method, c.path, rec.Code)
		}
	}
}

// The :8500 handler still requires the admin Bearer on admin routes.
func TestAdminHandler_ListenerStillRequiresBearer(t *testing.T) {
	e := newTestEnv(t)
	_ = e.srv.AdminHandler()
	mustStatus(t, e.do("GET", "/v1/admin/maintenance", "", nil), http.StatusUnauthorized)
	mustStatus(t, e.do("GET", "/v1/admin/changelog", e.adminTok, nil), http.StatusOK)
}
