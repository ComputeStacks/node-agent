package firewall

import (
	"strings"
)

// Cloud metadata service block.
//
// Cloud providers commonly serve instance metadata at the link-local address
// 169.254.169.254.
// A container's traffic to it is routed out through the host and masqueraded,
// so without a rule every container on a node can read the node's metadata:
// interface addresses, instance and disk IDs, SSH key comments, and anything
// later placed in user_data. The host firewall cannot block it in its forward
// path (a drop there would break the published-port DNAT), so it lives here,
// in DOCKER-USER, beside the isolation rules.
//
// The rule carries no interface match: every packet *forwarded* to that address
// is container traffic, whichever bridge it came from (project br-* networks,
// docker0, a network added later). The node's own access (cloud-init, agents on
// the host, host-network containers) leaves through OUTPUT, not FORWARD, and is
// untouched.
//
// REJECT rather than DROP, so a client fails at once instead of waiting out a
// timeout. IPv4 only: the well-known metadata endpoint is an IPv4 address.
//
// Placement: the rule must come before any DOCKER-USER rule that could accept
// or return the packet first. The three isolation rules are the exception --
// none of them can match it (it is not bridged, and it leaves on a non-bridge
// interface) -- so the isolation path may insert its rules above this one
// without forcing a re-apply here.
const (
	metadataRejectSpec = "-d 169.254.169.254/32 -j REJECT --reject-with icmp-port-unreachable"
	metadataFamily     = "IPv4"
	isoCondMetadata    = "metadata-block"
)

// metadataBlockPlaced reports whether the metadata REJECT is in DOCKER-USER with
// nothing ahead of it but the isolation rules.
func metadataBlockPlaced(lines []string) bool {
	want := "-A " + isoChain + " " + metadataRejectSpec
	for _, l := range lines {
		l = strings.TrimSpace(l)
		if !strings.HasPrefix(l, "-A ") {
			continue
		}
		if l == want {
			return true
		}
		if !isIsolationRule(l) {
			return false
		}
	}
	return false
}

func isIsolationRule(line string) bool {
	for _, spec := range []string{isoReturnSpec, isoDNATReturnSpec, isoDropSpec} {
		if line == "-A "+isoChain+" "+spec {
			return true
		}
	}
	return false
}

// ensureMetadataBlock makes DOCKER-USER reject forwarded traffic to the cloud
// metadata service. Steady state is reads only. Like the isolation rules, a
// misplaced copy is deleted before the re-insert, so the rule is briefly absent
// for a few shell-outs; the post-condition catches an apply that did not stick.
func ensureMetadataBlock() {
	bin := iptablesCmd()
	cond := isoCondition{family: metadataFamily, condition: isoCondMetadata}

	// No chain yet (docker not started): the isolation path already warns about
	// it, and the next reconcile installs the rule.
	if !chainExists(bin, isoChain) {
		shouldCaptureIsoFailure(cond, false)
		return
	}
	current, err := chainRules(bin, isoChain)
	if err != nil {
		// A failed read is not a verdict: leave the chain and the state alone.
		csFirewallLog().Warn("could not read DOCKER-USER; leaving the metadata service block as-is", "err", err.Error())
		return
	}
	if metadataBlockPlaced(current) {
		shouldCaptureIsoFailure(cond, false)
		return
	}

	csFirewallLog().Info("Blocking container access to the cloud metadata service in DOCKER-USER")
	deleteAllRules(bin, isoChain, metadataRejectSpec)
	if err := runIptables(bin, "-I "+isoChain+" 1 "+metadataRejectSpec); err != nil {
		csFirewallLog().Warn("failed to insert the metadata service block (xt_REJECT missing?)", "err", err.Error())
	}

	final, err := chainRules(bin, isoChain)
	if err != nil {
		csFirewallLog().Warn("could not re-read DOCKER-USER to verify the metadata service block", "err", err.Error())
		return
	}
	failed := !metadataBlockPlaced(final)
	if failed {
		csFirewallLog().Error("metadata service block not present/placed after apply", "docker-user", strings.Join(final, " | "))
	}
	if shouldCaptureIsoFailure(cond, failed) {
		isoCapture(cond, strings.Join(final, " | "))
	}
}
