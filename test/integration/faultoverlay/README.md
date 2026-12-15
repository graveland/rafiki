# Managed Claude compaction faults

Run `make test-claude-compaction-faults` against a disposable PostgreSQL test
DB (`RAFIKI_TEST_DSN`). Use isolated HOME and XDG paths as for the ordinary
integration suite. The ordinary suite runs the managed cases without injection.

The patch holds or faults specific production calls to test lost replies and
recovery. It never changes the tracked production source. The runner copies
current sources, checks and applies the patch to the copies, and creates a
fresh Go overlay. If a hunk no longer applies, update it against the current
call path; do not substitute prepatched source snapshots. The runner uses the
overlay for both the test harness and its subprocess builds. Only the
patched test harness honors the fault opt-in.

The injected failures must not manufacture exact stop proof: stop proofs
still come from the real fixture's exact launch. The rollback probe exercises
the guards on an already witnessed cut; it is not a replacement proof path.
