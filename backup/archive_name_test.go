package backup

import (
	"encoding/json"
	"testing"

	"cs-agent/backup/borg"
)

func TestCommittedArchiveName(t *testing.T) {
	var msg borg.ArchiveMessage
	if got := committedArchiveName(msg, "auto-2026-01-01T00:00:00"); got != "auto-2026-01-01T00:00:00" {
		t.Errorf("fallback: got %q", got)
	}
	msg.Archive.Name = "auto-2026-01-01T00:00:00-123"
	if got := committedArchiveName(msg, "auto-2026-01-01T00:00:00"); got != "auto-2026-01-01T00:00:00-123" {
		t.Errorf("borg name: got %q", got)
	}
}

func TestResultCarriesArchiveName(t *testing.T) {
	p := newProgress()
	p.Set("archive_name", "manual-m-2026-01-01T00:00:00")
	var m map[string]any
	if err := json.Unmarshal(p.Result(nil), &m); err != nil {
		t.Fatal(err)
	}
	if m["archive_name"] != "manual-m-2026-01-01T00:00:00" {
		t.Errorf("result_json = %v", m)
	}
}
