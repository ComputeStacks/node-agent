package gateway

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"testing"
	"time"

	"cs-agent/fleet/client"
	"cs-agent/fleet/identity"
	"cs-agent/httpapi"
	fleetv1 "cs-agent/proto/fleet/v1"
	agentstore "cs-agent/store"
)

// TestAgentClientEndToEnd runs the real agent fleet client against the
// gateway: enrollment, changelog ingestion into the inbox, a projected
// NOTIFY advancing the agent's acked cursor, and a relayed admin call.
func TestAgentClientEndToEnd(t *testing.T) {
	e := newConnectEnv(t)
	node := insertNode(t, e.s, "agent1", true, false)
	exec(t, e.s, `UPDATE nodes SET control_transport = 'fleet' WHERE id = $1`, node)
	insertToken(t, e.s, node, "tok-agent1", time.Hour)

	// Enroll as `cs-agent enroll` would.
	keyPEM, csr, err := identity.NewKeyAndCSR()
	if err != nil {
		t.Fatal(err)
	}
	resp, err := dial(t, e.cas, e.addr, nil).Enroll(ctxT(t), &fleetv1.EnrollRequest{Token: "tok-agent1", CsrDer: csr, AgentVersion: "e2e"})
	if err != nil {
		t.Fatal(err)
	}
	idDir := t.TempDir()
	rootPath := filepath.Join(idDir, "root.pem")
	if err := os.WriteFile(rootPath, resp.RootPem, 0o644); err != nil {
		t.Fatal(err)
	}
	ids := identity.NewStore(idDir, rootPath)
	if err := ids.Save(keyPEM, resp.CertChainPem); err != nil {
		t.Fatal(err)
	}

	st, err := agentstore.Open(t.TempDir(), agentstore.Options{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.Close() })
	bg := context.Background()
	for i := 0; i < 5; i++ {
		if _, err := st.CreateActionRequest(bg, fmt.Sprintf("a-%d", i), "proj-1", "restart", json.RawMessage(`{"n":`+strconv.Itoa(i)+`}`)); err != nil {
			t.Fatal(err)
		}
	}
	if _, _, err := st.PutLocalHold(bg, "e2e hold", "tester"); err != nil {
		t.Fatal(err)
	}
	_, hw, err := st.ChangelogPage(bg, 0, "", 1000, true)
	if err != nil || hw == 0 {
		t.Fatalf("agent changelog: hw=%d err=%v", hw, err)
	}
	inst, err := st.InstanceID(bg)
	if err != nil {
		t.Fatal(err)
	}
	exec(t, e.s, `UPDATE nodes SET agent_instance_id = $2 WHERE id = $1`, node, inst)

	api := httpapi.New(httpapi.Config{AdminTokenHash: "unused", MaxBodyBytes: 1 << 20}, st, nil)
	c := client.New(client.Deps{
		Store:        st,
		Identity:     ids,
		Admin:        api.AdminHandler(),
		AgentVersion: "e2e",
		Address:      e.addr,
		ServerName:   testServerName,
		DockerSocket: filepath.Join(idDir, "no-docker.sock"),
		Timing: client.Timing{
			BackoffMin: 10 * time.Millisecond, BackoffMax: 100 * time.Millisecond,
			Poll: 20 * time.Millisecond, Heartbeat: time.Hour, RenewCheck: time.Hour,
		},
	})
	ctx, cancel := context.WithCancel(bg)
	done := make(chan struct{})
	go func() { defer close(done); _ = c.Run(ctx) }()
	t.Cleanup(func() {
		cancel()
		select {
		case <-done:
		case <-time.After(10 * time.Second):
			t.Error("agent client did not stop")
		}
	})

	waitUntil(t, "inbox ingests the agent changelog", func() bool {
		return count(t, e.s, `SELECT count(*) FROM agent_changelog_inbox WHERE node_id = $1 AND instance_id = $2`, node, inst) == hw
	})
	if n := count(t, e.s, `SELECT count(*) FROM agent_changelog_inbox WHERE node_id = $1 AND entity_type = 'node_maintenance'`, node); n != 1 {
		t.Fatalf("node_maintenance rows %d", n)
	}
	if acked, _ := st.GetChangelogAcked(bg); acked != 0 {
		t.Fatalf("acked %d before projection", acked)
	}

	// The controller projects everything and notifies.
	exec(t, e.s, `UPDATE nodes SET changelog_cursor = $2 WHERE id = $1`, node, hw)
	notify(t, e.s, projectedChannel, fmt.Sprintf("%d:%s:%d", node, inst, hw))
	waitUntil(t, "agent acked advances", func() bool {
		acked, _ := st.GetChangelogAcked(bg)
		return acked == hw
	})

	// A relayed admin call through the socket API.
	waitUntil(t, "calls stream", func() bool { return e.srv.Registry.Connected(node, SessionCalls) })
	h := e.srv.APIHandler()
	code, out := postCall(t, h, strconv.FormatInt(node, 10), map[string]any{
		"method": "GET", "path": "/v1/admin/maintenance",
		"headers": map[string]string{"Authorization": "Bearer nope"},
	})
	if code != 200 || out["status"].(float64) != 200 {
		t.Fatalf("relay %d %v", code, out)
	}
	if ct := out["headers"].(map[string]any)["Content-Type"]; ct != "application/json" {
		t.Fatalf("content-type %v", ct)
	}
	body, _ := base64.StdEncoding.DecodeString(out["body_b64"].(string))
	if !json.Valid(body) {
		t.Fatalf("body %s", body)
	}
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest("GET", "/v1/nodes/"+strconv.FormatInt(node, 10)+"/status", nil))
	if rec.Body.String() != "{\"calls\":true,\"connect\":true}\n" {
		t.Fatalf("status %s", rec.Body.String())
	}
}
