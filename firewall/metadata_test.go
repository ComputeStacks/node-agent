package firewall

import (
	"strings"
	"testing"
)

// Every case runs against isoFake: nothing here may reach a real iptables.

func TestMetadataBlockPlaced(t *testing.T) {
	cases := []struct {
		name  string
		specs []string
		want  bool
	}{
		{"absent", nil, false},
		{"only the isolation rules", []string{isoReturnSpec, isoDNATReturnSpec, isoDropSpec}, false},
		{"first", []string{metadataRejectSpec, isoReturnSpec, isoDNATReturnSpec, isoDropSpec}, true},
		{"after the isolation rules", []string{isoReturnSpec, isoDNATReturnSpec, isoDropSpec, metadataRejectSpec}, true},
		{"behind a foreign rule", []string{"-j RETURN", metadataRejectSpec}, false},
		{"between isolation and a foreign rule", []string{isoReturnSpec, metadataRejectSpec, "-s 10.0.0.0/8 -j ACCEPT"}, true},
		{"a narrower look-alike does not count", []string{"-s 10.1.0.0/16 " + metadataRejectSpec}, false},
	}
	for _, c := range cases {
		if got := metadataBlockPlaced(strings.Split(isoListing(c.specs...), "\n")); got != c.want {
			t.Errorf("%s: got %v, want %v", c.name, got, c.want)
		}
	}
}

// The literal commands, against hardcoded text rather than the constants, so a
// change to the spec string cannot move both sides together.
func TestMetadataBlockGoldenTranscript(t *testing.T) {
	defer resetIsoTestState()()

	fake := newIsoFake(map[string][]isoReply{
		"iptables -S DOCKER-USER": {
			{out: isoListing(isoReturnSpec, isoDNATReturnSpec, isoDropSpec)},
			{out: isoListing(isoReturnSpec, isoDNATReturnSpec, isoDropSpec)},
			{out: isoListing(metadataRejectSpec, isoReturnSpec, isoDNATReturnSpec, isoDropSpec)},
		},
	}, "iptables -D ")
	isoExec = fake.exec

	ensureMetadataBlock()

	want := []string{
		"iptables -S DOCKER-USER",
		"iptables -S DOCKER-USER",
		"iptables -D DOCKER-USER -d 169.254.169.254/32 -j REJECT --reject-with icmp-port-unreachable",
		"iptables -I DOCKER-USER 1 -d 169.254.169.254/32 -j REJECT --reject-with icmp-port-unreachable",
		"iptables -S DOCKER-USER",
	}
	if !sameCalls(fake.calls, want) {
		t.Errorf("transcript:%s\nwant:%s", fmtCalls(fake.calls), fmtCalls(want))
	}
	if got := latchedIsoConditions(); got != "" {
		t.Errorf("latched after a good apply: %q", got)
	}
}

func TestMetadataBlockTranscripts(t *testing.T) {
	bin := "iptables"
	read := cmdRead(bin, isoChain)
	del := cmdDel(bin, metadataRejectSpec)
	ins := cmdInsert(bin, metadataRejectSpec)
	placed := isoListing(isoReturnSpec, isoDNATReturnSpec, isoDropSpec, metadataRejectSpec)

	cases := []struct {
		name     string
		replies  []isoReply
		failPref []string
		seed     []string
		want     []string
		latched  string
	}{
		{
			name:    "steady state is reads only",
			replies: []isoReply{{out: placed}},
			seed:    []string{"IPv4/" + isoCondMetadata},
			want:    []string{read, read},
		},
		{
			name: "misplaced behind a foreign rule: delete, re-insert at the top",
			replies: []isoReply{
				{out: isoListing("-j RETURN", metadataRejectSpec)},
				{out: isoListing("-j RETURN", metadataRejectSpec)},
				{out: isoListing(metadataRejectSpec, "-j RETURN")},
			},
			want: []string{read, read, del, del, ins, read},
		},
		{
			name:    "chain absent: nothing issued, state cleared",
			replies: []isoReply{{err: errIsoExec}},
			seed:    []string{"IPv4/" + isoCondMetadata},
			want:    []string{read},
		},
		{
			name:    "failed contents read: nothing issued, state left alone",
			replies: []isoReply{{out: isoListing()}, {err: errIsoExec}},
			seed:    []string{"IPv4/" + isoCondMetadata},
			want:    []string{read, read},
			latched: "IPv4/" + isoCondMetadata,
		},
		{
			name:     "insert fails: post-condition latches",
			replies:  []isoReply{{out: isoListing()}},
			failPref: []string{bin + " -D ", bin + " -I "},
			want:     []string{read, read, del, ins, read},
			latched:  "IPv4/" + isoCondMetadata,
		},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			defer resetIsoTestState()()
			seedIsoFailures(c.seed...)
			// The misplaced case's first -D succeeds and the second errors.
			replies := map[string][]isoReply{read: c.replies}
			if c.failPref == nil {
				replies[del] = []isoReply{{}, {err: errIsoExec}}
			}
			fake := newIsoFake(replies, c.failPref...)
			isoExec = fake.exec

			ensureMetadataBlock()

			if !sameCalls(fake.calls, c.want) {
				t.Errorf("transcript:%s\nwant:%s", fmtCalls(fake.calls), fmtCalls(c.want))
			}
			if got := latchedIsoConditions(); got != c.latched {
				t.Errorf("latched %q, want %q", got, c.latched)
			}
		})
	}
}

func TestMetadataBlockPagesOnceAndRecovers(t *testing.T) {
	defer resetIsoTestState()()

	var captured []string
	isoCapture = func(c isoCondition, detail string) {
		captured = append(captured, c.family+"/"+c.condition)
	}
	broken := func() {
		isoExec = newIsoFake(map[string][]isoReply{
			cmdRead("iptables", isoChain): {{out: isoListing()}},
		}).exec
		ensureMetadataBlock()
	}
	broken()
	broken()
	if want := []string{"IPv4/" + isoCondMetadata}; !sameCalls(captured, want) {
		t.Fatalf("captured %v, want %v (one page per failure, not per reconcile)", captured, want)
	}

	isoExec = newIsoFake(map[string][]isoReply{
		cmdRead("iptables", isoChain): {{out: isoListing(metadataRejectSpec)}},
	}).exec
	ensureMetadataBlock()
	broken()
	if len(captured) != 2 {
		t.Errorf("captured %v: a failure after recovery must page again", captured)
	}
}
