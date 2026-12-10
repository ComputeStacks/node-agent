package main

import (
	"bytes"
	"strings"
	"testing"
)

func runServe(t *testing.T, env map[string]string) (int, string) {
	t.Helper()
	for _, k := range []string{"DATABASE_URL", "FLEET_SERVER_NAMES", "FLEET_CA_PASSPHRASE", "FLEET_CA_DIR", "FLEET_LISTEN"} {
		t.Setenv(k, env[k])
	}
	var buf bytes.Buffer
	old := stderr
	stderr = &buf
	defer func() { stderr = old }()
	return run([]string{"serve"}), buf.String()
}

func TestServeConfigError(t *testing.T) {
	code, out := runServe(t, map[string]string{"FLEET_CA_PASSPHRASE": "s3cret-pass"})
	if code == 0 || !strings.Contains(out, "configuration") || !strings.Contains(out, "DATABASE_URL") {
		t.Fatalf("code %d, output %q", code, out)
	}
	if strings.Contains(out, "s3cret-pass") {
		t.Fatal("passphrase printed")
	}
}

func TestServeCAError(t *testing.T) {
	code, out := runServe(t, map[string]string{
		"DATABASE_URL":        "postgres://127.0.0.1:1/none",
		"FLEET_SERVER_NAMES":  "gateway.test",
		"FLEET_CA_PASSPHRASE": "s3cret-pass",
		"FLEET_CA_DIR":        t.TempDir(),
		"FLEET_LISTEN":        "127.0.0.1:0",
	})
	if code == 0 || !strings.Contains(out, "CA: ") || !strings.Contains(out, "root.pem") {
		t.Fatalf("code %d, output %q", code, out)
	}
	if strings.Contains(out, "s3cret-pass") {
		t.Fatal("passphrase printed")
	}
}

func TestServeRejectsArgs(t *testing.T) {
	var buf bytes.Buffer
	old := stderr
	stderr = &buf
	defer func() { stderr = old }()
	if code := run([]string{"serve", "extra"}); code != 2 {
		t.Fatalf("code %d", code)
	}
}
