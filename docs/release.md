# Cutting a release

The steps to release tsdb, in order, so that a later release is done the same way. A release is cut from
`main` when it is green; nothing is pushed or tagged until every step before it is done.

Machines and tools: a quiet x86-64 Linux machine with `gcc` 15 or 16, Podman (never Docker), `cargo`,
`python3`, a JDK 22+ and `mvn`. qemu-user (`qemu-x86_64`) is optional for the Sandy Bridge check.

## 1. Decide the version

- MAJOR.MINOR.PATCH. Before 1.0, a change of the disk format, metadata snapshot version, or peer protocol version is
  allowed in a minor release and must be in the changelog ([compatibility.md](compatibility.md)); a bug fix is a patch
  release.
- Bump `FORMAT_VERSION`, `META_SNAP_VERSION`, or `PL_CL_VERSION` only for a real change of the disk format, metadata
  snapshot, or peer/client protocol, and verify the compat ledger:
  - Run `tools/check-compat.sh --bin-dir build` (`make check-compat`, part of `make test`) against
    `tests/data/compat.txt`; if any tracked component macro changed without bumping its compat triple member (`disk`,
    `meta`, `peer`), bump the triple member and update `tests/data/compat.txt` when the release lands.
  - Whenever `META_SNAP_VERSION` bumps, generate and commit the golden metadata snapshot
    `tests/data/meta-snap-v<META_SNAP_VERSION>.bin` (`./build/test_meta --golden tests/data/meta-snap-v14.bin` for the
    current v14 baseline; `test_meta` fails if `META_SNAP_VERSION` differs from the newest golden in `tests/data/`).
    A bump of the disk or peer version alone keeps the file: it is what the last release wrote, and `test_golden_snapshot`
    names that release's triple.
  - Check that the refusal message (`STATEVER_WINDOW_MSG`) and the maintenance-window / export-import steps of
    `docs/compatibility.md` still describe the release.

## 2. Bump the version everywhere

Edit `VERSION`, then the other places that must say the same:

- `include/tsdb.h`: `TSDB_VERSION_MAJOR`, `_MINOR`, `_PATCH` and `TSDB_VERSION`
- `client/rust/Cargo.toml`, `client/rust-sys/Cargo.toml`, `client/rust-embedded/Cargo.toml`, `client/python/Cargo.toml`,
  `client/python-common/Cargo.toml`, `client/python-embedded/Cargo.toml`, `mcp/Cargo.toml`, `sql/Cargo.toml` (`version =`), the exact pins between them
  (`version = "=X.Y.Z"` of `intellistream-tsdb-client` and `intellistream-tsdb-embedded`, and
  `intellistream-tsdb-client==X.Y.Z` in `client/python-embedded/pyproject.toml`), and the
  matching entries in the `Cargo.lock` files (`cargo update -p intellistream-tsdb-client --offline` or edit the
  lines): every `client/*/Cargo.lock`, `mcp/Cargo.lock`, `sql/Cargo.lock`, and `tests/integration/rust/Cargo.lock` (a test crate
  that depends on the client; `cargo build --locked` there fails when it still names the old version)
- `client/java/pom.xml`, `client/java-embedded/pom.xml`, `client/java-native/pom.xml` (their versions and dependency on `tsdb-client`; build the portable `tsdb-client-native` release JAR with `make dist-java-native` / `-Pdist` so it bundles `build-dist/libtsdbclient.so`),
  `connectors/pulsar/pom.xml` (its version and `tsdb-client.version`)
- the version in the READMEs' jar and nar names (`grep -rnE "tsdb-(client|embedded|pulsar-sink)-0\." --include=*.md .`)

Then `make check-version`. It compares all of them with `VERSION`, and with what `build/tsdbd --version`
and `build/tsdb --version` print; `make test` runs it too.

## 3. Changelog and docs

- `CHANGELOG.md`: move "Unreleased" under the new version with its date; list what changed in plain
  language (Added, Changed, Fixed, Removed); keep "Known limitations" true; say the format, metadata snapshot, and
  protocol versions (the compat triple from `tsdbd --compat`).
- **Maintenance-window paragraph in `CHANGELOG.md`:** whenever any member of the compat triple (`FORMAT_VERSION`,
  `META_SNAP_VERSION`, or `PL_CL_VERSION`) moved since the previous release, add an explicit maintenance-window
  paragraph under the release heading stating which member(s) changed, that rolling upgrades are refused across the
  mismatch (`upgrade check`, `node prepare`, and peer `HELLO` name both triples), and the exact carry-over procedure
  (full `tsdb cluster backup` while serving -> stop every writer -> final `tsdb cluster backup` + `backup verify` ->
  stop all `tsdbd` -> export the final backup with the old release's `tsdb` via `tsdb cluster backup export DIR --id ID -o FILE` ->
  install the new release and start `tsdbd` on new, empty directories (`cluster init`, `node add`, `volume add`) ->
  `tsdb import --server ...` -> `tsdb cluster upgrade finish`, or run the shipped converter before starting; the
  paragraph must link `docs/cluster-operations.md#format-change` and say that rows acknowledged after the final
  backup's `P` are not carried over).
- Check every line of the changelog entry against the code, not against plans: e.g. each client's protocol
  version (`include/tsdb_protocol.h`, `client/rust/src/protocol.rs`, `client/java/.../Protocol.java`), and
  features the roadmap still lists as to do.
- `docs/compatibility.md`: the table at the top; what this release reads.
- `docs/roadmap.md`: what is done, what is next. README and AGENTS.md: numbers that changed.

## 4. Security review, then gates

Before the gates and the release benchmarks: a security review of everything changed since the previous
release (or the previous review). tsdb runs on backend systems behind network isolation, never on the
internet, and performance comes first, so the review reports major issues only: memory corruption from
network frames, files, export streams or client replies; one request or file that crashes the server or
exhausts its memory; data loss or corruption; writes outside the directories the user named. Fix those (at
the boundary, at no cost on hot paths) before tagging; hardening can wait.

From a clean checkout of the release commit, one after the other (run them detached and wait; the
long ones take minutes to an hour; see `.claude/skills/subagent-economy`):

```sh
make test                      # unit, integration and server tests, io_uring and epoll
make asan && make tsan         # memory errors and data races (asan starts with make clean)
make jepsen                    # fault injection, if anything about disk writes changed since the last release
make test-clients              # Rust, Python and Java clients against build/tsdbd
make integration-tests         # tsdbd + CLI + all clients end to end, uring and epoll
make dist                      # tsdb-VERSION-x86_64-linux.tar.gz in build-dist/ (checks glibc and ISA)
make dist-test                 # the tarball's own tests at every CPU level
make dist-check-almalinux10    # that suite inside AlmaLinux 10 (Podman)
make dist-check-sandybridge    # TSDB_CPU=v2, and under qemu -cpu Westmere/SandyBridge if installed
```

Every one must pass. A failure that is a flaky test is fixed or understood before the release, not
retried until green.

## Cluster gates

Before tagging a release that ships cluster changes, run the release-gate suite against the exact
release commit (`HEAD` or a commit SHA):

```sh
tools/check-compat.sh --bin-dir build         # compat triple + component ledger vs tsdbd/tsdb --compat
make upgrade-builds-test                      # bump/disk/meta/peer build triples & cross-triple refusals
make upgrade-test-long                        # full rolling + window upgrade gate across all geometries (once p2-roll/p2-window land; see §10.6)
tools/check-release-ops.sh                    # §14.4/§15.4 alert rules + §14.5/E54 runbook coverage
tools/release-gates.sh COMMIT --dry-run       # verify matrix completeness and suite targets
tools/release-gates.sh COMMIT                 # full suite gates + jepsen_cluster matrix (LANES=2, URING_LANES=1)
tools/release-gates.sh COMMIT --soak          # 72-hour soak (tests/cluster/soak.sh)
tools/release-gates.sh COMMIT --status        # passed / failed / remaining summary
tools/release-gates.sh COMMIT --resume        # run only missing runs and harness errors (exit 2) with seed = prev_seed + 1
tools/release-gates.sh COMMIT --waive RUN_ID:SEED "reason"   # clear a failed attempt (exit 1 that was not a wrong answer, or a repaired harness error)
```

By default `tools/release-gates.sh` extracts `COMMIT` with `git archive` into
`build-release/<full-commit>/` (use `NO_ARCHIVE=1` only when testing uncommitted work: it uses the binaries of
`build/` after asking `make` for them, and its manifest is bound to its own tree hash, never taken for an archive
run's), reads the
matrix from `jepsen_cluster --release-set`, and records one tab-separated manifest line per completed
attempt (`commit`, `tree`, `run_id`, `seed`, `args`, `machine`, `exit_code`, `wall_s`, `log_path`).
On a full release run it also runs `tools/check-release-ops.sh`, `make test`, `make upgrade-test`,
`make runbook-test`, and `make alert-test`, failing if any matrix entry or make target is missing. The two alert
gates (`check-alerts.sh --release` and `make alert-test`) fail when no `promtool` or local Prometheus image
(`docker.io/prom/prometheus:v3.15.0`, named in `tests/alerts/image.txt`; `podman pull` it once on the gate machine) is
there, because the PromQL unit tests are the point of them; the end-to-end part of `make alert-test` additionally wants a
`prometheus` binary or that image (`promtool` alone is not enough there).

- **A violation is never rerun.** A jepsen or soak run that exits 1 (a wrong answer, or a coverage check of the run
  itself: `jepsen_cluster` does not tell them apart) stays failed for this commit however a later attempt ends:
  `--status` and the final exit code say so, naming the first such seed and its log, and neither `--resume` nor a
  plain run starts it again. The manifest is the commit's, not the plan's: an exit 1 recorded under a subset filter
  (its run ids differ from the full matrix's) or by `--soak` counts in `--status` and the exit code of every later
  invocation for this commit, listed by run id, until it is waived. Fix the bug and gate the new commit. If the log shows that the run itself failed (its
  nemesis too slow, a server that never listened) and tsdb gave no wrong answer, `--waive RUN_ID:SEED "why"` records
  that in the manifest (`--status` prints every waiver); the run is then run again and has to pass. Exit 2 and
  other non-zero codes of the harness (a lane that was interrupted) are rerun by themselves, with the next seed, at
  most 3 attempts; after the third the run is failed and not started again until the cause is repaired and one of its
  attempts is waived (`--waive RUN_ID:SEED`, any non-zero attempt), which opens it for further attempts.
- **What counts as a pass.** Exit 0, at least the planned `--seconds`, and no `TSDBD`/`TSDB_CLI` override (a binary
  named in the environment is recorded in the manifest's args and the attempt is not counted). A smoke run of a few
  seconds therefore never satisfies a 300 s entry, and `--status` says `NOT A SIGN-OFF` while the plan is shorter than
  the release set; a full unfiltered run at shortened durations exits 1. Run smoke tests in a scratch `--dir`: an
  exit 1 of a short run is a failure of that directory's commit like any other.
- **Where the files go.** The manifest and logs are in `build-release/gates-<commit>/` (`gates-<commit>-noarchive/`
  with `--no-archive`, so an archive run never meets that manifest); the run scratch of every
  `jepsen_cluster` run is under `/var/tmp/tsdb-rg-<uid>/` (`RELEASE_RUNS_ROOT`), because the outagefs control sockets
  need a path below 108 bytes. With `--dir` the scratch is `DIR/runs`, and a `--dir` too long for those sockets is
  refused before the first run. `build-release/` is ignored by git.

- **Concurrency**: `LANES` (default `2`) caps parallel `jepsen_cluster` runs; `URING_LANES` (default
  `1` per machine) caps concurrent `io_uring` lanes so memlock stays within limits, running extra
  lanes on `epoll`. `GATE_MACHINE` (default `local`) labels the machine in the manifest.
- **Subset filters** (for targeted checks, not a release sign-off): `RELEASE_SET`, `RELEASE_GEOMS`,
  `RELEASE_WORKLOADS`, and `SECONDS`.
- **Expected machine hours** (docs/design-cluster-data.md §10.3, §10.5, §11): about **98
  machine-hours** per release commit before any reruns after fixes — roughly **26 hours** for the
  full cluster fault-injection matrix (300 s per run across `replicas=3`, `4+2`, `8+2`, `8+4`, and
  `16+4`, plus the upgrade and ops gates) and **72 hours** for `--soak` on one dedicated quiet
  machine.
- **RDMA**: the release set holds `rdma-qperr` runs (`--peer-rdma on`, forced queue-pair errors on live verbs links). They need
  a machine with an ACTIVE InfiniBand or RoCE port (a Soft-RoCE `rxe` device counts, `tools/setup-rxe.sh`) and libibverbs.
  `tools/release-gates.sh` checks `/sys/class/infiniband/*/ports/*/state` before it starts anything and refuses a host without
  one with exit 2 and the reason: run the whole gate on such a host (every run of a release gate is on one machine). The weekly
  cluster gate (`tools/cluster-gate.sh`) sends its RDMA lane to a fleet host tagged `ib` by itself.
- **Single-commit rule**: every manifest directory is bound to one exact commit SHA and tree hash.
  Results from an earlier commit are never carried across to a new commit; `--status`, `--resume`,
  and new runs refuse if the directory belongs to another commit. After any fix commit, start a
  fresh manifest directory (`--dir`) for the new commit.

## 5. Release benchmarks

On a quiet machine: nothing else running (no builds, tests, ClickHouse in the background), the CPU
governor on `performance` (`cpupower frequency-set -g performance`; put it back afterwards), each
measurement an average of several runs (at least 3; say how many in the table).

- Internal numbers: `build/codec-bench`, `build/type-bench`, `build/tsdb-bench`, `build/insert-bench`,
  `build/tsdbc-bench`, `build/fold-bench`. Update the tables in AGENTS.md and README.
- The full comparison with the other databases (`bench/dbcmp`, its README has the steps) and the 100
  billion row run against ClickHouse (`build/scale-bench`), in Podman, bound to 127.0.0.1. Update the
  README's comparison table and AGENTS.md. Note the versions of the other databases.
- A regression against the previous release is explained or fixed before the tag.

## 6. Tag and publish

```sh
git status                              # clean
tools/check-version.sh build            # still agrees
git commit -s -m "Release X.Y.Z"        # the bump, changelog and benchmark numbers (no session links)
git tag -s vX.Y.Z -m "tsdb X.Y.Z"       # an annotated tag; -s signs it if you have a key (else -a)
git push origin main vX.Y.Z
```

Write the release text first, if the changelog section alone is not what the release page should say:
`docs/releases/vX.Y.Z.md` (`tools/release-notes.sh vX.Y.Z` prints what the page will get).

The push of the tag starts the release workflow on GitHub (`.github/workflows/release.yml`); nothing else is
done by hand, and `gh` is not needed. It:

1. checks out exactly the tag; checks its signature if `main` has `.github/release-signers` (an ssh
   allowed_signers file, read from `main`, never from the tag); checks that `VERSION` is the tag without its `v`
   (and without a `-rc.N`); and runs `make dist`, `make dist-test`, `make dist-check-sandybridge` and
   `make dist-check-almalinux10` there (`.github/scripts/release-build.sh`; the build id in BUILDINFO and
   `--version` is the tag). The run's summary names the CPU and the highest level the suite ran (v2, v3, v4 or zen5);
2. writes `tsdb-X.Y.Z-x86_64-linux.tar.gz.sha256` beside the tarball and attests the tarball's build provenance;
3. creates the GitHub release "tsdb X.Y.Z" as a draft (aimed at the commit it built), uploads the two files and only
   then publishes it. The text is `docs/releases/vX.Y.Z.md` as it is at the tag, else as it is on the branch the
   workflow ran from, else the tag's CHANGELOG section. A tag with a suffix (`v1.0.0-rc.1`, on a commit whose
   `VERSION` is `1.0.0`) becomes a prerelease, never "latest", with the tarball `tsdb-1.0.0-rc.1-x86_64-linux.tar.gz`.

**When the runner lacks AVX-512 + VBMI** (GitHub's runners often lack AVX-512 or VBMI), the zen4/zen5 (or v4)
code of the tarball did not run, and the release stays a draft with its files attached. On an AVX-512 + VBMI
machine (AMD Zen 4/5 or Intel Ice Lake+), download the tarball from the draft (the release page; drafts are
visible to maintainers), check it against the `.sha256`, unpack it and run `tests/run-tests.sh` (`test_levels`
must say "this CPU has zen5"); then press "Publish release" on the draft. Do not
run the workflow again for this: a new build has another checksum.

The tarball on the release page is CI's build (Ubuntu 24.04's compiler), and builds are not bit-for-bit
reproducible (BUILDINFO has the build time), so its checksum differs from any other `make dist`; the release text
points to the attached `.sha256` file instead of quoting one, and the attestation ties the file to the run.

To run it again for a tag that exists (a failed run, or a tag pushed before the workflow existed, as v0.9.0):
GitHub -> Actions -> release -> Run workflow, **Use workflow from: tag `vX.Y.Z`**, tag `vX.Y.Z`. The build
provenance attestation names the ref the run was started from as the source, so only a run from the tag gets one;
a tag older than the workflow (v0.9.0) can only run from `main`, and gets no attestation. A draft that a failed run
left is completed. A release that is already published keeps its text, which you edit on the release page (the
run warns when it is not the text it would have written); if it already has the two files, the run refuses unless
`replace` is ticked, because a new build has another checksum and whoever downloaded the old one holds that. With
`replace`, the new files are uploaded first and the old ones deleted only once both are stored. If the tag moves
while a run is going, the run fails rather than attach a build of another commit.

Who may release is whoever may push a `v*` tag. On GitHub, limit that with a tag ruleset (Settings -> Rules ->
Rulesets: target tags `v*`, restrict creations, updates and deletions to the maintainers). To have the workflow
check the tag's signature, commit `.github/release-signers` to `main` in ssh's allowed_signers format (one line
per key: `EMAIL namespaces="git" ssh-ed25519 AAAA...`); a tag not signed by one of those keys is then refused.

For v0.9.0: the release page may already exist from before the workflow. Its text may quote the checksum of a
local build (`44cf88...`), which no attached file has: after the run, replace the text on the page with
`docs/releases/v0.9.0.md` (`tools/release-notes.sh v0.9.0`).

Publishing the clients (crates, the Python wheel, Maven) is not set up yet; when it is, add the steps here.

## 7. After the release

- Start "Unreleased" in the changelog. Leave `VERSION` as it is until the next bump (a development build
  shows `X.Y.Z (build vX.Y.Z-N-gHASH)`).
- Write down in `docs/roadmap.md` what the release left for the next one.
