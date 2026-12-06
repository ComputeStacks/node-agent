package borg

import (
	"encoding/json"
	"math/rand"
	"reflect"
	"strconv"
	"strings"
	"time"

	"github.com/getsentry/sentry-go"
	"github.com/hashicorp/go-hclog"
	"github.com/spf13/viper"
)

// lockWait returns the borg --lock-wait value for an operation, falling back to
// the global backups.borg.lock_wait when no per-op override is configured.
//
// Two operations override it, for related but not identical reasons. A scheduled
// `create` uses a long wait so it rides out an in-agent compact/prune (both hold
// borg's exclusive lock) instead of failing fast and missing a backup. `restore`
// uses a shorter one: the same contention would roll a restore back, but its
// extract waits with the service stopped and the volume already moved aside, so
// the wait is bounded rather than maximised. Both values, and that reasoning, live
// in config/config.go.
func lockWait(op string) string {
	if v := viper.GetString("backups.borg.lock_wait_" + op); v != "" {
		return v
	}
	return viper.GetString("backups.borg.lock_wait")
}

// benignCreateWarnings are the `borg create` warning msgids that do NOT mean the archive
// came out short of the volume. Measured on borg 1.4.4:
//
//	FileChangedWarning  "<file>: file changed while we backed it up" — the file IS in the
//	                    archive; its content may be a torn read.
//
// What the set encodes is not "harmless" but the narrower thing the customer is owed: the
// archive still matches the volume. FileChangedWarning qualifies because the file is in
// the archive at all; what it cannot promise is that the copy is not torn.
//
// Still an allowlist rather than a denylist, and every entry is a captured record rather
// than an assumption about what borg "probably" means. What stays OFF the list, and why:
//
//   - BackupPermissionError exits borgWarningExit at the same WARNING severity, and its
//     file is absent from the archive while still sitting on the volume (verified: `borg
//     list` omits it, nfiles is short). Keeping that one failing is the whole point of the
//     set, and the same goes for its sibling BackupIOError and the generic BackupError.
//   - BackupRaceConditionError is the one that looks like it belongs here and does not.
//     borg raises it when a path's type or inode changed between its name-based stat and
//     the fd-based fstat in the type handler, which reads like the same "live volume in
//     flux" story as the entry above — but borg SKIPS the file (measured: nfiles came back
//     exactly as short as the record count), and the path still holds a file on the volume.
//     Absent from the archive, present on the volume: that is the permission error's
//     category, not this set's.
//   - BackupFileNotFoundError ("<file>: stat: [Errno 2] No such file or directory:
//     '<file>'") is the one this set carried for a release and no longer does, and it is
//     now settled by a post-create verification (verify.go) rather than by this set. For a
//     plain file it is genuinely benign — deleted between borg listing its directory and
//     stat'ing it, so absent from the archive AND from the volume. The measurement that
//     took it back off is a DIRECTORY renamed mid-walk, which raises the same record and
//     lands squarely in BackupRaceConditionError's category: absent from the archive,
//     present on the volume. Three facts, all measured on borg 1.4.4:
//     (a) the whole subtree is lost from the archive under EITHER name, in either rename
//     direction (50 files each way). borg snapshots the parent's entry list with
//     scandir_inorder — ordered by INODE, not by name — and walks that snapshot, so
//     whether the new name "sorts earlier" has nothing to do with it;
//     (b) borg emits exactly ONE record, for the directory itself, and none for the
//     entries under it. So the blast radius is one warning per lost directory and
//     unbounded in files: at scale, 170 warnings over 8,500 files silently absent, with
//     the backup reported green;
//     (c) nothing in the output tells it apart from a benign delete. An `rm -rf` of a
//     directory mid-walk produces a BYTE-IDENTICAL normalized record stream — same exit
//     code, same single record, same nfiles. --list, --stats, --json nfiles, --progress,
//     --debug, BORG_EXIT_CODES=modern, `borg info`, `borg diff`, `borg check` and
//     re-stat'ing the warned path were each tried and none of them separates the two.
//     The structural reason: borg's _rec_walk raises at the stat, before the item's type
//     is known, the parent's DirEntry (which carries d_type) is never passed into the
//     recursion, and the JSON record schema is a fixed four-field whitelist.
//     So it stays OFF this set — the record alone still proves nothing — and Create hands
//     a run whose only disqualifying records are this one to verifyVanishedWith, which
//     compares the committed archive with the volume. What that proves is narrower than
//     "nothing was lost": every file and directory now on the volume with a timestamp
//     older than the backup's start is in the archive at the same path. A file renamed
//     mid-walk and then written carries no old timestamp and is not checked; a renamed
//     directory keeps its mtime and is (measured). verify.go states the limits in full.
//     createCommand's exclude for WordPress's write probe still matters: that probe was
//     the dominant producer of this warning, and borg no longer walks it.
//
// An unrecognised warning must fail rather than be assumed harmless. When one does, the
// task carries borg's own message, so widening this set is a deliberate, evidenced decision
// rather than a silent default.
var benignCreateWarnings = map[string]bool{
	"FileChangedWarning": true,
}

func (a *Archive) Create() (ArchiveMessage, *LogMessage) {
	var borgResponse ArchiveMessage
	var log LogMessage
	if a.Repository == nil {
		log.Message = "Missing Repository"
		return borgResponse, &log
	}

	if reflect.ValueOf(a.Repository.Container).IsNil() {
		return borgResponse, &LogMessage{Message: "Missing backup container"}
	}

	// generateName reads the repository (borg list), so it can fail for borg's own
	// reasons — a held lock, a missing repository — not only because no name could be
	// composed. Report whichever it was.
	if nameErr := a.generateName(); nameErr != nil {
		return borgResponse, nameErr
	}

	// Never inherit a previous run's warning: Warning is an out-param on the receiver
	// and an Archive can be reused.
	a.Warning = nil

	res := a.Repository.RunBorgWarnTolerant("borg create", createCommand(a.archivePath(), viper.GetString("backups.borg.compression"), lockWait("create")))

	// Decoded first, before the failure check: on a non-zero exit the payload is the
	// only thing that can say whether borg wrote an archive at all.
	borgResponse, decoded := decodeArchiveMessage(res.Response)

	verifiedVanished := false
	if res.Failure != nil && !wroteCompleteArchive(res, decoded, borgResponse.Archive.ID) {
		if !verifiableVanishedCreate(res, decoded, borgResponse.Archive.ID) {
			return ArchiveMessage{}, a.createFailure(res)
		}
		// Only vanished paths (and torn reads) stand between this run and a success. borg
		// cannot say whether a vanished path was a delete or a renamed directory; the
		// archive and the volume can. See verify.go for what this proves and what it does
		// not.
		verdict, verifyErr := a.verifyVanished(borgResponse.Archive.Name)
		if verifyErr != nil {
			// Fail closed: no verdict is not a pass. The task reports borg's own record,
			// exactly as it would have without the verification.
			borgLogger().Warn("Could not verify a backup with vanished paths", "repo", a.Repository.Name,
				"archive", borgResponse.Archive.ID, "error", verifyErr.Error())
			return ArchiveMessage{}, a.createFailure(res)
		}
		if verdict.missing > 0 {
			return ArchiveMessage{}, a.verificationFailure(res, verdict)
		}
		res.Failure = vanishedWarning(res)
		verifiedVanished = true
	}

	// Sync reports the repository's observed state (size + archive list) up into
	// control.db, and it is owed for the archive borg just wrote on every path that
	// reports success — including the warned one, and whether or not the --json payload
	// could be read back.
	a.Repository.Sync()

	if res.Failure != nil {
		// borg's warning tier over an archive that holds the volume. Not a failure, so
		// it does not travel in the return value — Create's contract is that a non-nil
		// *LogMessage means the backup failed. The caller publishes a.Warning.
		a.Warning = res.Failure
		if verifiedVanished {
			// INFO, not WARN: the verification settled the warning, and backup_warning
			// carries it to the task result.
			_, vanished, _ := vanishedRecords(res.Response)
			borgLogger().Info("Completed backup; vanished paths verified", "archive", borgResponse.Archive.ID,
				"vanished", vanished, "warning", res.Failure.Message)
			return borgResponse, nil
		}
		borgLogger().Warn("Completed backup with warnings", "archive", borgResponse.Archive.ID,
			"msgid", res.Failure.MsgID, "warning", res.Failure.Message)
		return borgResponse, nil
	}

	if decoded {
		borgLogger().Info("Completed backup", "archive", borgResponse.Archive.ID, "duration", hclog.Fmt("%.5f", borgResponse.Archive.Duration))
		return borgResponse, nil
	}
	// Still a success, and still a nil error: the exit code is what says whether borg
	// wrote the archive, and it exited 0. The caller records the backup and advances
	// last_backup, which is correct — what was broken was reporting success on a
	// NON-zero exit, and the funnel above now prevents that.
	borgLogger().Warn("Backup appears to have succeeded, but there was an error decoding the response data from borg.")
	return ArchiveMessage{}, nil
}

// createFailure picks the reason to report for a create that wroteCompleteArchive
// refused, and logs it — RunBorgWarnTolerant deliberately logs create's warning tier at
// DEBUG only, because only this function knows whether the warning was accepted.
//
// It prefers the record that disqualified the run over failureRecord's severity-based
// pick, for the reason nonBenignCreateWarning explains. Two cases keep res.Failure:
//
//   - a docker fault, where the command may never have run and that fact outranks
//     anything in the output (and where a msgid must not become machine-actionable —
//     see dockerFailure);
//   - any exit other than the warning tier, where borg's ERROR record outranks a WARNING
//     and failureRecord has already chosen correctly.
func (a *Archive) createFailure(res ExecResult) *LogMessage {
	failure := res.Failure
	if !res.DockerFault && res.ExitCode == borgWarningExit {
		if offender := nonBenignCreateWarning(res.Response); offender != nil {
			failure = offender
		}
	}
	borgLogger().Warn("Backup failed", "repo", a.Repository.Name, "exitCode", res.ExitCode,
		"msgid", failure.MsgID, "reason", failure.Message)
	return failure
}

// wpWriteProbeExclude is the `borg create` --exclude argument for WordPress's filesystem
// write probe, quoted for the shell.
//
// get_filesystem_method() in wp-admin/includes/file.php writes
// `<context>/temp-write-test-<uniqid>`, stat()s it and deletes it milliseconds apart, to
// decide whether PHP may write directly. Every install does it.
//
// Provenance, separated deliberately, because the three kinds of claim below are not
// equally strong and a later reader should not have to guess which is which:
//
//   - REPORTED (operator, 2026-08-10): backups failing daily on this fleet, with the
//     captured record naming
//     `html/wordpress/wp-content/temp-write-test-6a7a669ec0ba20-05577252`. That is one
//     captured example plus the operator's statement of frequency.
//   - MEASURED (borg 1.4.4, this image, see below): the pattern's matching behaviour and
//     the fact that an excluded path raises no record at all.
//   - NOT ESTABLISHED: what share of BackupFileNotFoundError across the fleet this probe
//     accounts for. It is plausibly most of it on WordPress volumes and nobody has counted.
//     Do not let this comment become the citation for a number it does not contain.
//
// The reason it matters: BackupFileNotFoundError is deliberately NOT in
// benignCreateWarnings. Create now settles a run whose only disqualifying records are that
// one by comparing the archive with the volume (verify.go), but that costs a full archive
// listing and volume walk, and it fails closed — so a probe borg never walks is still
// better than one it has to verify after the fact.
//
// Excluding is better than judging after the fact: borg tests the pattern BEFORE it stats
// the entry, so the probe raises no record at all and there is no verdict to make.
// Measured on borg 1.4.4 against a directory whose entries cannot be stat'ed (mode r--,
// so readdir works and stat gets EACCES): without the pattern both entries produce a
// record, with it only the un-excluded one does.
//
// Regex style, and end-anchored, on measurement rather than taste. Same borg, fixture
// carrying the captured path plus customer files that merely share the prefix:
//
//   - borg's DEFAULT --exclude style is fnmatch, anchored at the archive root. A bare
//     `temp-write-test-*` matched only a probe sitting at the top of the volume and left
//     `html/wordpress/wp-content/temp-write-test-…` — the real one — in the archive.
//   - `sh:**/temp-write-test-*` matched at every depth, but its trailing `*` also matches
//     names the probe never has: it dropped `temp-write-test-data/keep.txt` and
//     `temp-write-test-notes.txt`, customer files this has no business touching. Note the
//     subtree loss is not a property of shell-style patterns — in borg 1.x ANY exclude that
//     matches a directory prunes everything under it, this one included. What was wrong
//     with the shell pattern is its breadth, not its style.
//   - This pattern matches the shape WordPress actually generates and nothing else — a
//     no-prefix uniqid() with more_entropy, its dot replaced by a dash: hex, a dash,
//     digits. It removed all three probes and kept both of those files.
//
// The classes are matched, not counted: PHP's uniqid() length is not a contract, and a
// pattern that quietly stopped matching after a PHP upgrade would bring the daily failure
// back with no signal.
//
// Residual risk, stated plainly because an exclude is the one thing that cannot be caught
// later: a DIRECTORY whose name happens to fit hex-dash-digits is pruned with everything
// under it, and because borg never walks an excluded path there is no warning, no record,
// and nothing for any post-create check to notice (the verification in verify.go skips the
// same paths, by the same pattern, precisely because borg never archived them). This is
// the deliberate cost of removing the verdict rather than judging it — narrower than the
// prefix glob, but not zero, and it is invisible by construction rather than merely
// unreported.
//
// Single-quoted here because Repository.run joins the command with spaces and hands the
// whole string to `sh -c` — unquoted, the shell would try to glob it.
const wpWriteProbeExclude = `'re:` + wpWriteProbePattern + `'`

// wpWriteProbePattern is the regex body of wpWriteProbeExclude, shared with the
// post-create verification (wpWriteProbeRE) so the paths borg excludes and the paths the
// verification skips cannot drift apart.
const wpWriteProbePattern = `(^|/)temp-write-test-[0-9a-f]+-[0-9]+$`

// createCommand builds the `borg create` command.
//
// NO --error, deliberately: it filters the WARNING record that says which file warned
// and why, which is what left a successful backup of a busy volume reporting "borg
// create exited 1: no diagnostic output" and what wroteCompleteArchive needs in order to
// tell a torn file from a missing one. Same call Archive.Delete already makes. Dropping
// it adds nothing to the clean path — borg 1.4.4 emits zero records on an rc 0 create
// either way (measured).
//
// It touches createStartStamp first, in the same shell and immediately before borg: the
// stamp's mtime is the reference time the post-create verification measures "older than
// the backup" against, taken from the filesystem clock that stamps the volume's entries.
// The && chain means borg never runs without a fresh stamp.
//
// A pure function of its inputs, so its flag set is testable without docker or viper;
// Create reads the configuration and passes it in.
func createCommand(archivePath, compression, lockWaitSecs string) []string {
	cmd := []string{"touch " + createStartStamp + " && cd /mnt/data && borg --log-json"}
	cmd = append(cmd, "--lock-wait "+lockWaitSecs)
	cmd = append(cmd, "create --one-file-system --json --numeric-ids --exclude-caches")
	cmd = append(cmd, "--exclude "+wpWriteProbeExclude)
	cmd = append(cmd, "--compression "+compression)
	cmd = append(cmd, archivePath)
	cmd = append(cmd, ".")
	return cmd
}

// createWarnings returns every log record in a create response, in order.
//
// Separate from failureRecord, which returns the single best record to quote as a
// failure reason: the gate needs ALL of them, because one benign warning alongside one
// data-affecting warning must not read as benign. borg emits one record per warned file.
//
// It reuses scanBorgOutput's definition of a record, so a --json data payload — pretty-
// printed or compact — contributes nothing, and a non-JSON line contributes nothing
// either. Nothing is filtered out beyond that: an unexpected record makes
// wroteCompleteArchive refuse the downgrade, which is the safe direction.
func createWarnings(response string) []LogMessage {
	var warnings []LogMessage
	for _, l := range scanBorgOutput(response) {
		if !l.isRecord {
			continue
		}
		warnings = append(warnings, l.record)
	}
	return warnings
}

// definiteLossCreateMsgIDs are the create warnings whose meaning is unambiguous: borg could
// not read the file, logged it, skipped it, and committed an archive without it — so the
// file is absent from the archive and STILL ON THE VOLUME. That is the shape an operator has
// to act on, because the data exists and the backup does not have it.
//
// BackupFileNotFoundError is deliberately absent, and that is the whole point of the set.
// It is AMBIGUOUS: the path vanished between borg's readdir and its stat, which is a plain
// delete (the archive still matches the volume) far more often than it is a directory
// renamed mid-walk (a subtree lost). Nothing borg emits tells those apart — see
// benignCreateWarnings — so on its own it settles nothing (Create runs the post-create
// verification when it is the only disqualifying record), and it is the worst of the
// candidates to QUOTE when a better-defined one is also present.
var definiteLossCreateMsgIDs = map[string]bool{
	"BackupPermissionError":    true,
	"BackupIOError":            true,
	"BackupRaceConditionError": true,
	"BackupError":              true,
}

// nonBenignCreateWarning returns the record to report for a create that wroteCompleteArchive
// refused, or nil when every record is benign (or there are none).
//
// It exists so that a refused create reports the warning that disqualified it. failureRecord
// cannot do that job: it picks by severity, and every create warning is levelname WARNING
// with a msgid, so its tie-break never fires and the FIRST record wins — whichever file borg
// happened to walk first. On a volume with both a busy file and an unreadable one, that
// reported "file changed while we backed it up" (the harmless one) for a backup that failed
// because a different file was missing from the archive entirely, telling the operator the
// opposite of what happened.
//
// Two passes rather than one, and the reason is a matter of scale rather than taste. A
// create emits ONE record per warned file, and on a live volume the vanished-path records
// are the loud majority — 1,181 of them in the measurement quoted in exec.go. Reporting the
// first disqualifying record therefore means reporting a vanished path essentially every
// time, burying the single BackupPermissionError that says a file is missing from the
// archive while still sitting on the volume. Only ONE record reaches result_json; the rest
// are DEBUG-only, so whatever this picks is the entire diagnosis the operator gets.
//
// The fallback is the first non-benign record, so a response carrying only ambiguous ones
// still reports the truthful reason it failed. Same preference-for-which-record-to-quote
// that extractFailure applies on the restore path, and it never changes the VERDICT: the
// backup fails either way, and this only decides which of its records is worth the operator's
// attention.
func nonBenignCreateWarning(response string) *LogMessage {
	records := createWarnings(response)
	for _, w := range records {
		if definiteLossCreateMsgIDs[w.MsgID] {
			offender := w
			return &offender
		}
	}
	for _, w := range records {
		if !benignCreateWarnings[w.MsgID] {
			offender := w
			return &offender
		}
	}
	return nil
}

// wroteCompleteArchive reports whether a non-zero `borg create` nonetheless wrote an
// archive that holds the volume, and may therefore be reported as a success.
//
// Every term is load-bearing:
//
//   - DockerFault: Container.Exec returns a HARDCODED 1 on a docker-level fault, and one
//     of those paths returns the full captured output with it. borg's real exit code is
//     then unknown and may have been 2, so the exit code below means nothing.
//   - borgWarningExit: anything else is borg's error tier, never downgradeable.
//   - decoded and a non-empty archive id: borg's own statement that it committed an
//     archive. Nothing else in the response proves it.
//   - at least one record: an rc 1 with nothing to inspect gives no grounds to call the
//     warning benign, which is also exactly the old behavior if --error ever comes back.
//   - every record benign: see benignCreateWarnings. BackupPermissionError exits with
//     the same code at the same severity and means a file is missing from the archive.
//
// A refusal here is not always the end: a run refused only for BackupFileNotFoundError
// (beside, at most, benign records) goes to the post-create verification — see
// verifiableVanishedCreate. This function's answer stays what borg's records alone can
// prove.
func wroteCompleteArchive(res ExecResult, decoded bool, archiveID string) bool {
	if res.DockerFault || res.ExitCode != borgWarningExit {
		return false
	}
	if !decoded || archiveID == "" {
		return false
	}
	warnings := createWarnings(res.Response)
	if len(warnings) == 0 {
		return false
	}
	for _, w := range warnings {
		if !benignCreateWarnings[w.MsgID] {
			return false
		}
	}
	return true
}

// decodeArchiveMessage reads `borg create --json`'s payload out of a create response.
// ok is false when nothing usable came back.
//
// The payload is extracted rather than unmarshalled whole, because create runs without
// --error: a warning run's response is one --log-json record PER WARNED FILE followed by
// the payload — several concatenated JSON documents, which will not unmarshal as one.
// Dropping the records leaves the payload, and the archive id in it is what proves borg
// committed an archive, which is what wroteCompleteArchive turns on.
//
// scanBorgOutput's isRecord is reused so there is ONE definition of "is a log record"
// for both the failure path and this one, rather than a second that can drift from it. A
// pretty-printed payload's lines are individually unparseable and so are individually
// not records, and a compact payload parses but carries no Message or MsgID, so both
// survive intact.
//
// An archive id that decoded empty counts as "nothing usable", exactly like a response
// that would not unmarshal at all. Go ignores unknown fields, so anything shaped
// unlike the payload — a --log-json record, a stats line — unmarshals cleanly into an
// all-zero ArchiveMessage; the old code took that for a decoded payload and logged
// `Completed backup archive= duration=0.00000`, a completion line naming no archive and
// claiming a zero duration. There is nothing for a caller to do with an ArchiveMessage
// that has no id, so it takes the same "succeeded, but the response could not be
// decoded" path.
//
// It fails safe: a non-record line that is not part of the payload makes the rejoin
// invalid JSON, ok is false, and the gate then fails the run.
func decodeArchiveMessage(response string) (ArchiveMessage, bool) {
	var payload []string
	for _, l := range scanBorgOutput(response) {
		if l.isRecord {
			continue
		}
		payload = append(payload, l.raw)
	}
	if len(payload) == 0 {
		return ArchiveMessage{}, false
	}
	var msg ArchiveMessage
	if err := json.Unmarshal([]byte(strings.Join(payload, "\n")), &msg); err != nil {
		borgLogger().Debug("Unmarshal Error on Borg Backup Response", "error", err.Error(), "raw", response)
		return ArchiveMessage{}, false
	}
	if msg.Archive.ID == "" {
		borgLogger().Debug("Borg Backup Response carried no archive id", "raw", response)
		return ArchiveMessage{}, false
	}
	return msg, true
}

// extractCommand builds the `borg extract` command.
//
// NO --error, deliberately, and this is the flag's worst placement of the three: on
// extract, borg's WARNING tier is exactly the set of PARTIAL restores, so --error blinds
// the agent to the only records that can explain one. Measured on borg 1.4.4 with the
// agent's own flags:
//
//   - an extract that filled the destination filesystem exited 1 and printed NOTHING with
//     --error ("borg extract exited 1: no diagnostic output"); the same run without it
//     emitted {"msgid":"BackupOSError","message":"big.bin: write: [Errno 28] No space left
//     on device","levelname":"WARNING"} — the one record naming the file and the errno;
//   - an unmatched include path exited 1 and printed nothing with --error, versus
//     IncludePatternNeverMatchedWarning naming the pattern without it;
//   - the out-of-space run that escalates to rc 2 emits the same BackupOSError WARNING
//     beside a top-level ERROR whose entire message is "Local Exception", so even at the
//     error tier the WARNING is the only useful record (see extractFailure).
//
// Same call Archive.Delete and createCommand already make.
//
// Dropping it does not make the clean path noisy — a clean extract emits no records with
// or without the flag (measured) — but rc 0 is not unconditionally silent either:
// container.go exports BORG_RELOCATED_REPO_ACCESS_IS_OK=yes on every backup container, so
// a repository whose path has changed answers borg's prompt and logs a question_prompt /
// question_env_answer pair at rc 0. extractRecords filters those out.
//
// A pure function of its inputs, so its flag set is testable without docker or viper;
// Restore reads the configuration and passes it in.
func extractCommand(archivePath string, filePaths []string, lockWaitSecs string) []string {
	cmd := []string{"cd /mnt/data && borg --log-json"}
	cmd = append(cmd, "--lock-wait "+lockWaitSecs)
	cmd = append(cmd, "extract --numeric-ids")
	cmd = append(cmd, archivePath)
	for _, p := range filePaths {
		cmd = append(cmd, shellQuote(p))
	}
	return cmd
}

// extractRecords returns every log record in an extract response, in order.
//
// This is the per-file detail of a restore. Without --error borg emits one record per item
// it could not extract, and those records are what name the paths that did not come back;
// a failure reason can carry only one of them, so the caller gets the whole list and
// decides what to publish.
//
// It is built on createWarnings so there is ONE definition of "is a log record" in this
// package rather than a second scan of the response that can drift from it. Despite the
// name, that helper is not create-specific: it returns the records and filters nothing.
//
// Three kinds of record are dropped, none of which says anything about the restore, and
// all three are exclusions failureRecord and readRepoResponse already make:
//
//   - borg.output.stats, the --stats table, which bypasses borg's level filter and so
//     tends to be the loudest thing present while explaining nothing;
//   - question_prompt and question_env_answer, borg's interactive protocol. These are why
//     the filter is not optional. container.go sets BORG_RELOCATED_REPO_ACCESS_IS_OK=yes,
//     so a restore from a repository that has moved emits, AT RC 0, a prompt reading
//     "Warning: The repository at location /repo2 was previously located at /repo\nDo you
//     want to continue? [yN] " followed by its env answer (measured on 1.4.4). Publishing
//     that would tell a customer their successful restore had warned about something.
//
// Nothing else is filtered. An unrecognised record is reported, which is the safe
// direction here: whether the restore failed is settled by borg's exit code before this
// list is read, so a record nobody anticipated can only add information — it can never
// turn a good restore into a failed one, which is precisely what the check this replaces
// (readArchiveRestoreResponse on a clean exit) would have done once --error was dropped.
//
// The LIST is deliberately unbounded — how many of these may ride in a task's result_json
// is the caller's policy, not a property of the response — but each MESSAGE is capped, at
// maxReasonBytes and with the same explicit marker classify uses. This is the boundary
// where records leave the borg layer for a task result, and it is the only place that cap
// can be applied once: from here a record reaches the reason (via extractFailure, which
// hands back a record classify never saw and therefore never capped) and the task output.
// Neither is bounded by borg — a path is PATH_MAX, and the traceback record measured on an
// out-of-space extract runs past a kilobyte on its own.
func extractRecords(response string) []LogMessage {
	var records []LogMessage
	for _, r := range createWarnings(response) {
		if r.Name == "borg.output.stats" {
			continue
		}
		if r.Type == "question_prompt" || r.Type == "question_env_answer" {
			continue
		}
		r.Message = truncateReason(r.Message)
		records = append(records, r)
	}
	return records
}

// perItemExtractMsgIDs are the msgids borg attaches to a record that names ONE path and
// why that path failed, as opposed to a verdict about the whole command.
//
// borg raises BackupWarning(path, e) per item and print_warning_instance takes the msgid
// from the WRAPPED exception's class, so these are borg's own BackupError subclass names.
// BackupOSError is the one measured on 1.4.4 ("big.bin: write: [Errno 28] No space left on
// device"); its siblings are listed because which one arrives depends only on which
// OSError subclass borg caught, and they are the same shape of record with the same
// meaning.
//
// Note what this set cannot do, and is not used for: it does not separate lost data from
// lost metadata. The same BackupOSError carries both `write:` (file truncated) and
// `attrs:` (content fine, an ACL did not apply) — only the op token in the message text
// tells them apart. So this is a preference for which record to QUOTE, never grounds to
// downgrade a failed extract.
var perItemExtractMsgIDs = map[string]bool{
	"BackupOSError":            true,
	"BackupPermissionError":    true,
	"BackupIOError":            true,
	"BackupFileNotFoundError":  true,
	"BackupRaceConditionError": true,
	"BackupError":              true,
}

// genericExtractMsgID is borg's top-level "something threw" record. Measured on an
// out-of-space extract as {"levelname":"ERROR","msgid":"Exception","message":"Local
// Exception"} — emitted alongside the WARNING that actually names the file.
const genericExtractMsgID = "Exception"

// extractFailure picks the reason to report for a failed `borg extract`, mirroring
// Archive.createFailure's job of overriding failureRecord's severity-based pick where that
// pick is measurably the wrong record.
//
// It exists for one measured shape. When ENOSPC surfaces in truncate_and_attrs inside the
// item context's __exit__ it escapes as a top-level exception, so borg exits 2 and emits
// THREE records: the BackupOSError WARNING naming the file and the errno, an ERROR with
// msgid Exception whose entire message is "Local Exception", and an untagged ERROR
// traceback. failureRecord ranks ERROR above WARNING and prefers a msgid on ties, so it
// quotes the one record that says nothing — the operator was told "(Exception) Local
// Exception" about a restore that ran out of disk on a file borg had already named.
//
// The override is keyed on that single msgid and nothing else — not on severity, not on
// the exit code — because every other ERROR verdict is a real one that a per-item warning
// must not displace:
//
//   - IntegrityError, LockTimeout and Archive.DoesNotExist describe the whole command;
//   - a record with an EMPTY msgid is the case that matters most, because failureRecord
//     promotes a non-JSON line into a msgid-less reason and that line may be the only
//     diagnosis in the response (`sh: borg: not found`).
//
// Under this rule none of them can be replaced. A docker fault cannot reach the override
// either: dockerFailure deliberately strips the msgid from a fault's reason, so
// res.Failure.MsgID is empty on every DockerFault path and the msgid test below rejects it
// without needing a DockerFault term of its own.
//
// When the override does not fire, res.Failure is returned untouched and nothing is lost —
// the per-item records travel back to the caller through extractRecords regardless.
func extractFailure(res ExecResult, records []LogMessage) *LogMessage {
	if res.Failure == nil || res.Failure.MsgID != genericExtractMsgID {
		return res.Failure
	}
	for _, r := range records {
		if !perItemExtractMsgIDs[r.MsgID] {
			continue
		}
		perItem := r
		// RunBorg already logged this failure at WARN, but it logged failureRecord's
		// pick — the record that says "Local Exception". This is the line that says
		// which file and which errno.
		borgLogger().Warn("Restore failed", "exitCode", res.ExitCode,
			"msgid", perItem.MsgID, "reason", perItem.Message)
		return &perItem
	}
	return res.Failure
}

// Restore extracts an archive over /mnt/data, restoring the whole of it unless
// filePaths names specific files to pick out (DEPRECATED).
//
// It returns borg's log records and, second, the reason the restore failed — records
// first, failure second, the shape Archive.Delete already uses. A non-nil second value
// means the restore failed; the records are the per-file detail either way, and on a
// successful extract they are informational (see extractRecords for what rc 0 can still
// log). EVERY non-zero exit is a failure: unlike create there is no benign tier to
// recognise, because borg's extract warnings mean either that a file was not written or
// that an include path matched nothing, and both leave /mnt/data short of the archive.
//
// filePaths is no longer reached in practice: restore.Restore refuses a request carrying
// file_paths before anything is moved, because the snapshot hook empties the whole of
// /mnt/data and a named-path extract then puts back only what was named. The parameter
// stays here because the borg-level capability is real and tested; refusing it is a
// policy, and it belongs to the orchestration that owns the snapshot.
//
// It does NOT move the volume's existing contents aside, and it does not roll anything
// back: the restore hooks own the snapshot and its rollback, in one place each.
//
// It used to do both, in parallel with the hooks doing the same thing, and the overlap
// was unreachable rather than harmless. Two consequences, both fatal once a non-zero
// exit is honoured:
//
//   - It re-ran the mysql strategy's snapshot command against a /mnt/data that the hook
//     had already emptied, where the glob does not expand and mv exits non-zero with
//     nothing wrong — failing every mysql restore.
//   - When both rollbacks ran, this one moved the snapshot back into /mnt/data and then
//     rollbackRestoreMysql's `rm -rf /mnt/data/*` deleted it, leaving nothing in either
//     place. The backup container is AutoRemove, so there was nothing left to recover
//     from.
//
// Removing it also fixes an asymmetry: the internal rollback only ever ran on the
// docker-fault path, so a borg failure — the path that actually fires — rolled back
// nothing at all. Every failure now returns non-nil to one caller, restore.Restore,
// which calls rollbackRestore for all of them.
func (a *Archive) Restore(filePaths []string) ([]LogMessage, *LogMessage) {
	if reflect.ValueOf(a.Repository.Container).IsNil() {
		return nil, &LogMessage{Message: "Missing backup container"}
	}

	res := a.Repository.RunBorg("borg extract", extractCommand(a.archivePath(), filePaths, lockWait("restore")))

	borgLogger().Debug("Restore Response", "output", res.Response)

	records := extractRecords(res.Response)

	if res.Failure != nil {
		return records, extractFailure(res, records)
	}

	// The clean-exit check this replaces called readArchiveRestoreResponse, which treats
	// ANY non-question record as a failure. That was survivable only while --error kept
	// the response empty; without the flag it would fail a good restore over a record borg
	// logged without setting an exit code. Removing it is safe BECAUSE the exit was 0:
	// every path that warns during an extract goes through print_warning/add_warning or
	// calls set_ec(EXIT_WARNING) directly, so rc 0 is borg's own statement that nothing
	// warned. readArchiveRestoreResponse stays in the package for ExportTar, which runs
	// without --error already and only consults it behind a non-zero exit.
	if len(records) > 0 {
		// Symmetric with create's "Completed backup with warnings": the restore stands,
		// and the caller publishes the records.
		borgLogger().Warn("Completed restore with warnings", "archive", a.Name,
			"msgid", records[0].MsgID, "warning", records[0].Message)
	}
	return records, nil
}

func (a *Archive) Info() (*ArchiveResponse, *LogMessage) {
	if reflect.ValueOf(a.Repository.Container).IsNil() {
		return &ArchiveResponse{}, &LogMessage{Message: "Missing backup container"}
	}
	var archiveResponse ArchiveResponse

	// --bypass-lock is required here, not an optimization. backups.borg.lock_wait
	// defaults to 1 second (only lock_wait_create is longer) and a held exclusive
	// lock makes `info` exit 2 with msgid LockTimeout — so now that a non-zero exit
	// is honoured, without the bypass every export, delete and restore that overlaps
	// a backup of the same volume would fail at this existence check. Exports are
	// designed to coexist with backups: backup creation deliberately does not take
	// the per-repo mutex, and the export itself reads with --bypass-lock. That only
	// worked because the LockTimeout record unmarshals into ArchiveResponse as
	// all-zero fields, so this function reported success and hid the timeout.
	// `info ::archive --bypass-lock` under a held exclusive lock exits 0 with no
	// record; `info` is read-only and the mutation that follows takes its own lock,
	// so the bypass preserves today's concurrency rather than trading it away.
	// --lock-wait stays, and this ordering (globals before the subcommand) is what
	// was measured working.
	cmd := []string{"borg --log-json --bypass-lock"}
	cmd = append(cmd, "--lock-wait "+viper.GetString("backups.borg.lock_wait"))
	cmd = append(cmd, "info --error --json")
	cmd = append(cmd, a.archivePath())

	res := a.Repository.RunBorg("borg info", cmd)

	if res.Failure != nil {
		return nil, res.Failure
	}

	marshalErr := json.Unmarshal([]byte(res.Response), &archiveResponse)

	if marshalErr != nil {
		sentry.CaptureException(marshalErr)
		borgLogger().Error("Error unmarshaling json", "function", "Archive.Info", "error", marshalErr.Error())
		return nil, &LogMessage{Message: marshalErr.Error()}
	}

	return &archiveResponse, nil
}

func (a *Archive) Delete() ([]LogMessage, *LogMessage) {
	var results []LogMessage

	if reflect.ValueOf(a.Repository.Container).IsNil() {
		return results, &LogMessage{Message: "Missing backup container"}
	}

	// No --error here: it suppresses the WARNING-level record that carries borg's own
	// diagnosis of a failure (e.g. "Archive X not found (1/1).") while the --stats
	// records bypass the level filter, so a failed delete reported nothing but the
	// stats table. Dropping --error costs nothing on success — borg 1.4.4 emits the
	// same eight INFO stats records either way.
	cmd := []string{"borg --log-json"}
	cmd = append(cmd, "--lock-wait "+viper.GetString("backups.borg.lock_wait"))
	cmd = append(cmd, "delete --stats --force")
	cmd = append(cmd, a.archivePath())

	borgLogger().Debug("Raw Delete Command", "cmd", strings.Join(cmd, " "))

	res := a.Repository.RunBorg("borg delete", cmd)

	// This site alone used to hand-roll the non-zero-exit check, because it could not
	// rely on the old gate; that check was exactly the funnel's rule, so it collapses
	// to this. The reason is borg's own diagnosis rather than the --stats table (which
	// says only "Deleted data: 0 B" and reads like the cause when it isn't), the exit
	// code is in res.ExitCode and the funnel's log line, and the full response is at
	// DEBUG there.
	if res.Failure != nil {
		return results, res.Failure
	}

	// A clean exit is a successful delete even when nothing was printed: the lone ""
	// element below fails to unmarshal and is skipped, leaving results empty. (The
	// gate this replaces returned a pointer to a ZERO LogMessage in that case, failing
	// the task with the reason "() " and skipping Sync.)
	list := strings.Split(res.Response, "\n")
	for _, d := range list {
		var result LogMessage
		if jErr := json.Unmarshal([]byte(d), &result); jErr != nil {
			continue
		}
		results = append(results, result)
	}
	a.Repository.Sync()

	// "repository", not "volume": Repository.Name is the volume that OWNS the repository
	// the archive was deleted from, which on a cross-volume delete is not the volume the
	// task named.
	borgLogger().Info("Completed Archive Delete event", "repository", a.Repository.Name, "archive", a.Name)
	return results, nil
}

// generateName gives the archive a name that does not collide with one already in
// the repository. It returns nil on success, otherwise the reason it could not.
//
// A bare bool was indistinguishable: a failed `borg list` and a genuinely
// un-nameable archive both surfaced as "Unable to generate unique archive name",
// hiding borg's own diagnosis of the first. The two synthesized reasons below carry
// no MsgID, so they can never be mistaken for a verdict borg reported; only the
// Contents() path returns borg's record.
func (a *Archive) generateName() *LogMessage {
	if a.Repository == nil {
		// Unreachable from Create, which checks this first; kept so the method is
		// safe on its own.
		return &LogMessage{Message: "Missing Repository"}
	}
	contents, contentsErr := a.Repository.Contents()
	if contentsErr != nil {
		return contentsErr
	}
	// Expand {utcnow} here rather than leaving it to borg, so the collision check below
	// compares the name borg will actually commit. Left to borg, the template never
	// matched an existing name, and two backups in the same second failed with
	// Archive.AlreadyExists instead of getting a suffix.
	a.Name = expandUTCNow(a.Name, archiveClock())
	randNum := rand.Intn(10000-10) + 10
	for _, i := range contents.Archives {
		if i.Name == a.Name {
			a.Name = a.Name + "-" + strconv.Itoa(randNum)
			break
		}
	}
	if a.Name == "" {
		return &LogMessage{Message: "Unable to generate unique archive name"}
	}
	return nil
}

// utcNowPlaceholder is borg's {utcnow} placeholder, in the form resolveArchiveName uses.
// borgUTCNowLayout is borg's default rendering of it, so a name expanded here is the
// name borg would have committed.
const (
	utcNowPlaceholder = "{utcnow}"
	borgUTCNowLayout  = "2006-01-02T15:04:05"
)

// archiveClock is the time generateName expands {utcnow} with; a variable so a test can
// pin two creates to the same second.
var archiveClock = time.Now

// expandUTCNow replaces every {utcnow} in name with now in UTC, as borg would.
func expandUTCNow(name string, now time.Time) string {
	return strings.ReplaceAll(name, utcNowPlaceholder, now.UTC().Format(borgUTCNowLayout))
}

// archivePath is the archive argument for a borg command line, shell-quoted.
//
// Every borg command here runs through `sh -c` as one joined string, and the archive
// name comes from the controller (a customer-chosen backup name, or one decoded from a
// URL), so it must never reach the shell unquoted. Quoting changes nothing borg sees:
// borg still receives "::<name>", placeholders included.
func (a *Archive) archivePath() string {
	return shellQuote("::" + a.Name)
}

// shellQuote renders s as a single POSIX shell word that the shell passes through
// literally: wrapped in single quotes, with each embedded single quote closed, escaped
// and reopened.
func shellQuote(s string) string {
	return "'" + strings.ReplaceAll(s, "'", `'\''`) + "'"
}
