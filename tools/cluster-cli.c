/* SPDX-License-Identifier: AGPL-3.0-only */
/*
 * `tsdb cluster ...`: the admin ops of tsdbd's cluster thread (server/cluster.c), sent to a server's peer address.
 * No directory: the CLI holds no cluster state; it authenticates with the cluster secret (--secret-file) and prints
 * what the server answers.
 *
 * Structured as a verb table (`cl_verbs[]`: {words, min/max args, flags, encoder, printer, help}) with one shared
 * argument parser and one leader-following RPC loop (one hop on CLUSTER_ERR_NOTLEADER). Exit codes: 0 ok, 1 refused
 * or failed, 2 usage error.
 *
 * Status views (E44, §15.4, D24):
 *   tsdb cluster status [--json] PEER --secret-file F
 *   tsdb cluster status volumes [--json] PEER --secret-file F
 *   tsdb cluster status volume V [--json] PEER --secret-file F
 *   tsdb cluster status disks [--json] PEER --secret-file F
 */
#include "bkexport.h"
#include "cbackup.h"
#include "bkstore.h"
#include "tsdb.h"
#include "cluster.h"
#include "restore.h"
#include "compat_triple.h"
#include "cprepare.h"
#include "cupgrade.h"
#include "meta.h"
#include "place.h"
#include "raft/raft.h"
#include "tls.h"

#include <ctype.h>
#include <errno.h>
#include <fcntl.h>
#include <inttypes.h>
#include <limits.h>
#include <poll.h>
#include <signal.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/wait.h>
#include <time.h>
#include <unistd.h>

int cluster_cli(int argc, char **argv);                                      /* tools/tsdb-cli.c */
int cluster_user_cli(int argc, char **argv);                                 /* tools/cluster-user-cli.c */
int bkexport_cli(int argc, char **argv);                                     /* tools/bkexport.c */
int cluster_user_first_check(const char *name, const char *pwfile);          /* cluster-user-cli.c */
int cluster_user_add_first(const char *addr, const uint8_t *secret, size_t slen, const char *name, const char *pwfile);

/* ------------------------------------------------------------------ top-level help text */

/* The one text of the cluster commands: `tsdb cluster` (or help, --help) prints it on stdout and exits 0; a mistake in
 * a command prints the same on stderr and exits 2. docs/cluster-preview.md has the longer story. */
static const char cl_help[] =
    "tsdb cluster: the commands of tsdbd's cluster (a 0.x preview: replicated and erasure-coded volumes,\n"
    "failover and moves; docs/cluster-preview.md is the tutorial).\n"
    "\n"
    "usage: tsdb cluster secret FILE\n"
    "       tsdb cluster create [-n] [-o KEY=VAL]... [--volume NAME]... [REDUNDANCY] NODE1 [NODE2 ...] --secret-file F\n"
    "       tsdb cluster add PEER NEW_PEER [NEW_PEER ...] --secret-file F\n"
    "       tsdb cluster list PEER [-H] [--json] --secret-file F\n"
    "       tsdb cluster offline PEER NODE [--for DUR | --drain | --out] --secret-file F\n"
    "       tsdb cluster online PEER NODE --secret-file F\n"
    "       tsdb cluster replace PEER OLD (NEW | STORE | --cancel) --secret-file F\n"
    "       tsdb cluster get PEER [all | KEY[,KEY...]] [-H] [--json] --secret-file F\n"
    "       tsdb cluster set PEER [--version N] KEY=VALUE... --secret-file F\n"
    "       tsdb cluster init PEER --secret-file F [options]\n"
    "       tsdb cluster node add PEER NEW_PEER --secret-file F\n"
    "       tsdb cluster node hold PEER NODE (--for DUR | --release) --secret-file F\n"
    "       tsdb cluster node out|destroyed PEER NODE --secret-file F\n"
    "       tsdb cluster node drain PEER NODE [--cancel] --secret-file F\n"
    "       tsdb cluster node replace PEER OLD (NEW | --cancel) --secret-file F\n"
    "       tsdb cluster node prepare PEER NODE (--to FILE [--for 30m] | --cancel) --secret-file F\n"
    "       tsdb cluster disk out|replace PEER NODE STORE --secret-file F\n"
    "       tsdb cluster disk class PEER NODE STORE nvme|ssd|hdd --secret-file F\n"
    "       tsdb cluster volume add PEER NAME [--replicas N | --redundancy ec=K+M|replicas=N] --secret-file F\n"
    "       tsdb cluster volume gc resume PEER VOLUME --secret-file F\n"
    "       tsdb cluster volume force-leader PEER VOLUME NODE --secret-file F\n"
    "       tsdb cluster volume transfer PEER VOLUME NODE --secret-file F\n"
    "       tsdb cluster volume move PEER VOLUME --log --from NODE --to NODE [--cancel [--force]] --secret-file F\n"
    "       tsdb cluster volume move PEER VOLUME --pos P --to NODE --secret-file F\n"
    "       tsdb cluster volume redundancy PEER VOLUME (ec=K+M | replicas=N | --cancel) --secret-file F\n"
    "       tsdb cluster replica reset PEER VOLUME NODE --secret-file F\n"
    "       tsdb cluster status PEER [--tree|-t | --json] --secret-file F\n"
    "       tsdb cluster status volumes [--json] PEER --secret-file F\n"
    "       tsdb cluster status volume V [--json] PEER --secret-file F\n"
    "       tsdb cluster status disks [--json] PEER --secret-file F\n"
    "       tsdb cluster iostat PEER [-v] [-l] [-q] [-p] [--json] [--node N] --secret-file F [INTERVAL [COUNT]]\n"
    "       tsdb cluster settings show [--json] PEER --secret-file F\n"
    "       tsdb cluster settings set PEER [--version N] KEY=VALUE... --secret-file F\n"
    "       tsdb cluster balance PEER [--apply] --secret-file F\n"
    "       tsdb cluster upgrade check PEER --to FILE --secret-file F\n"
    "       tsdb cluster upgrade status PEER [--json] --secret-file F\n"
    "       tsdb cluster upgrade finish PEER [--without NODE]... --secret-file F\n"
    "       tsdb cluster restore-data PEER --from DIR [--cluster-uuid UUID] [--id ID] [--redundancy R] --secret-file F\n"
    "       tsdb cluster backup export DIR [--cluster-uuid UUID] [--id ID] [--volumes L] -o FILE\n"
    "       tsdb cluster user add|passwd|drop|grant|revoke|list|import PEER ... --secret-file F\n"
    "       tsdb cluster help [VERB]\n"
    "\n"
    "  PEER and NEW_PEER are a server's peer address, host:port (tsdbd --cluster, its --peer-port and --advertise).\n"
    "  No directory: these commands talk to a running server and keep no state of their own. The secret file is the\n"
    "  one every server was started with (tsdbd --cluster-secret-file); it is never given on the command line.\n"
    "  When cluster peer mTLS is enabled, pass --peer-tls-cert F --peer-tls-key F --peer-tls-ca F\n"
    "  [--peer-tls-min-version 1.2|1.3] (or set cluster.peer.tls.* in tsdb.properties).\n"
    "\n"
    "  secret FILE         make a new cluster secret (32 random bytes as hex, mode 0600). Never overwrites a file.\n"
    "                      Copy it to every server, by a safe way.\n"
    "  create [RED] N1...  zpool-style one-shot cluster bootstrap: initialises N1, joins N2..Nk, waits for quorum,\n"
    "                      applies -o KEY=VAL properties, and creates any --volume NAME with RED (mirror/replicas3,\n"
    "                      raidz2/ec4+2, ec8+2, ec8+4, ec16+4). Use -n / --dry-run to preview the plan.\n"
    "  add PEER N1 [N2..]  zpool-style batch join: add one or more running tsdbd peers to the cluster.\n"
    "  list PEER           zpool-style one-line cluster capacity and health summary (-H scriptable, --json).\n"
    "  iostat PEER [I [C]] zpool-style per-node and per-disk I/O statistics: capacity, read/write/sync ops,\n"
    "                      bandwidth, average wait latencies (-l), active/queued depths (-q), per-disk breakdown\n"
    "                      (-v), raw parsable values (-p), and JSON/NDJSON (--json).\n"
    "  offline PEER NODE   take NODE offline for maintenance (default: hold 30m; --for DUR, --drain, or --out).\n"
    "  online PEER NODE    bring a held or draining NODE back online (releases hold or cancels drain).\n"
    "  replace PEER A B    replace a node (OLD NEW or OLD --cancel) or disk store (NODE 32-hex STORE).\n"
    "  get PEER [KEYS]     zpool-style property inspection (all or comma/space-separated keys; -H, --json).\n"
    "  set PEER K=V...     zpool-style alias for `settings set` (change live cluster properties).\n"
    "  init PEER           create the cluster on one server that is in no cluster yet. It becomes node 1 and the\n"
    "                      leader. Settings are fixed here, for the life of the cluster.\n"
    "  node add PEER NEW   add the server at NEW (it must be running with --cluster and in no cluster yet) to the\n"
    "                      cluster that PEER belongs to; PEER may be any member. The members vote\n"
    "                      in groups of 1, 3 or 5 (at most --voters); the rest watch and take a voter's place when\n"
    "                      one is lost. A witness (tsdbd --witness) is added the same way.\n"
    "  node hold PEER NODE (--for DUR | --release)  hold NODE against automatic OUT for DUR (e.g. 30m, 2h; at most\n"
    "                      1 day), or release an active hold.\n"
    "  node out PEER NODE  mark NODE out immediately so its log replicas and stripe positions rebuild elsewhere.\n"
    "  node drain PEER NODE [--cancel]  mark NODE draining to move every log replica and stripe position off it\n"
    "                      before marking it out automatically (--cancel returns a live draining node to up).\n"
    "  node replace PEER OLD (NEW | --cancel)  move every log replica and stripe position of OLD directly onto NEW\n"
    "                      (which must be up, accept volumes, have chunk stores if OLD holds stripe positions, and\n"
    "                      hold none of OLD's volumes); OLD is held while the replace runs and marked out once empty.\n"
    "                      --cancel clears an active replace and releases OLD's hold.\n"
    "  node destroyed PEER NODE  declare an OUT node permanently destroyed (final; frees its peer address and\n"
    "                      identity; more than M destroyed stripe holders mark an EC volume LOST).\n"
    "  node prepare PEER NODE (--to FILE [--for 30m] | --cancel)  prepare NODE for rolling upgrade (one server at a\n"
    "                      time): checks FILE's compat triple before holding anything (exit 3 on mismatch), verifies\n"
    "                      margin >= 1 without NODE, holds NODE from OUT for --for (default 30m), drains its volume\n"
    "                      leaderships and hands off Raft leadership; ends automatically once NODE restarts and\n"
    "                      rejoins every ISR and stripe group, on --cancel, or at expiry.\n"
    "  disk out PEER NODE STORE  mark store STORE (32 hex chars) on NODE out immediately; readable chunk stores\n"
    "                      drain locally onto sibling capacity stores, failed stores rebuild locally or elsewhere.\n"
    "  disk replace PEER NODE STORE [--force]  mark an OUT or DOWN store destroyed so a newly initialised\n"
    "                      replacement disk at the same path takes its uses (a disk with a new path: restart tsdbd\n"
    "                      with it). Refused while the store is still draining its chunks (--force: destroy it anyway).\n"
    "  disk class PEER NODE STORE nvme|ssd|hdd  change store STORE's recorded class and drain/move data that no\n"
    "                      longer belongs on that class.\n"
    "  volume add PEER NAME  a replicated volume called NAME on N servers (the cluster's --replication by default).\n"
    "                      The leader of the group picks its number and its servers; each of them makes the\n"
    "                      volume's directory (v<number> in its --dir) and opens it. Clients create and find\n"
    "                      series inside the volume they name. Its leader sends every write to the other copies.\n"
    "                      --redundancy ec=K+M (K 1 to 16, M 1 to 4): settled parts are erasure coded across a\n"
    "                      stripe group of K+M members with a chunk store up (picked once, never renumbered); its\n"
    "                      log is kept on M+1 servers and min_isr is M. replicas=N is --replicas N.\n"
    "  volume gc resume PEER VOLUME  turns the orphan collection of an erasure-coded volume (a name, else a\n"
    "                      number) back on. It stops after a force-leader (and a restore, once built; status:\n"
    "                      gc_suspended 1) until an operator has checked that no chunk the volume still needs\n"
    "                      would be taken for an orphan.\n"
    "  volume salvage PEER VOLUME [--force] [--from-backup DIR [--cluster-uuid UUID]]  retire permanently lost settled\n"
    "                      .ec objects (more than M positions on destroyed members) via MK_DROP_OBJ, or with\n"
    "                      --from-backup DIR put back lost objects from the newest complete backup in DIR and drop\n"
    "                      only those no backup holds (never touching objects that are not lost). Refuses while an\n"
    "                      OUT stripe holder may still return unless --force is given.\n"
    "  volume force-leader PEER VOLUME NODE  when no ISR member of volume number VOLUME is up (clients get\n"
    "                      UNAVAILABLE NO_OWNER), makes the replica on node NODE its leader. Unclean: writes\n"
    "                      acknowledged past that replica's log end are lost; the leader of the group logs its log\n"
    "                      end beside the commit point of the last ISR shrink.\n"
    "  volume transfer PEER VOLUME NODE  hands the leadership of volume number VOLUME to NODE, an in-sync copy:\n"
    "                      writes pause while the leader drains to it (at most --transfer-wait-ms).\n"
    "  volume move PEER VOLUME --log --from A --to B  moves the copy on node A to node B: B is added and filled,\n"
    "                      then A is removed (--log: B catches up from the log and a snapshot; --cancel stops a\n"
    "                      move that has not removed A yet; --force: even if the volume then takes no writes until\n"
    "                      a lost copy has been replaced).\n"
    "  volume move PEER VOLUME --pos P --to B  moves stripe position P of erasure-coded volume VOLUME to node B\n"
    "                      (B is marked filling with the previous holder kept until whole).\n"
    "  volume redundancy PEER VOLUME (ec=K+M | replicas=N | --cancel)  converts VOLUME online between replicated\n"
    "                      and erasure-coded geometries (grow -> record -> reencode/unsettle -> drop -> shrink).\n"
    "                      Returns immediately; track progress with `tsdb cluster status volume VOLUME`.\n"
    "  replica reset PEER VOLUME NODE  gives the copy on NODE (neither the leader nor in sync) a new identity: its\n"
    "                      directory is set aside as v<N>.lost-<rid> and it is rebuilt from a snapshot.\n"
    "  status PEER         what that server knows: its role, the leader, quorum, settings, every member (up or\n"
    "                      down, incarnation, when it was last heard), health summary, volumes and users. Views:\n"
    "                      `status volumes`, `status volume V`, `status disks`. `--json` on each (`help status`).\n"
    "  settings show PEER  show current cluster settings and settings_version (marks live vs init-only; `--json`).\n"
    "  settings set PEER KEY=VALUE...  change one or more live cluster settings in one atomic CAS proposal (init-only\n"
    "                      keys such as lease_ms and replication are refused per D25; `help settings`).\n"
    "  balance PEER [--apply]  show the cluster balancer's planned moves across log replicas, EC stripe positions,\n"
    "                      and leaders (dry-run by default). With `--apply`, override the 25% automatic plan cap and\n"
    "                      run the plan at 5% concurrent bounds.\n"
    "  upgrade check PEER --to FILE  run `FILE --compat` and compare its compat triple with the cluster's (exit 0\n"
    "                      if rolling upgrade is possible, 3 if a maintenance window is needed).\n"
    "  upgrade status PEER [--json]  show the cluster compat triple, cluster version, mixed-builds duration,\n"
    "                      prepared member, and per-member builds, triples, levels, rules, and heartbeat ages.\n"
    "  upgrade finish PEER [--without NODE]...  raise the cluster version once every non-OUT/non-DESTROYED member\n"
    "                      reports the new level (`--without NODE` may skip DOWN members).\n"
    "  backup PEER --to DIR [--volumes L] [--wait S]  take a physical incremental cluster backup into DIR and wait\n"
    "                      until BACKUP_DONE commits (`help backup`).\n"
    "  backup status PEER                             show the running backup, per-volume progress, the last ones.\n"
    "  backup abort PEER                              abort the running backup (refused once it is being finished).\n"
    "  backup list DIR [--cluster-uuid UUID]          list backups recorded in DIR (offline).\n"
    "  backup verify DIR [ID] [--cluster-uuid UUID]   verify MANIFEST, manifests, files, and decoded parts (offline).\n"
    "  backup delete DIR ID [--cluster-uuid UUID]     delete backup ID and sweep unreferenced files/objects (offline).\n"
    "  backup export DIR   verify an offline cluster backup in DIR and write a portable TSDBDUMP export stream\n"
    "                      (`--cluster-uuid`, `--id`, `--volumes`, `-o FILE`; no running cluster needed).\n"
    "\n"
    "  user ...            users and grants of the whole cluster, kept by the group (`tsdb cluster user` says how).\n"
    "                      init --superuser NAME --password-file F makes the first superuser.\n"
    "  help [VERB]         show this overview, or detailed help (and JSON keys) for VERB.\n"
    "\n"
    "  init options (each takes a whole number above 0; defaults in brackets):\n"
    "    --replication N         copies of every volume the cluster will keep [3]\n"
    "    --min-isr N             copies that must be in sync for a write to count, at most --replication [1]\n"
    "    --node-timeout-ms MS    a server is marked down after this long without a heartbeat [3000]\n"
    "    --heartbeat-ms MS       how often servers report, below --node-timeout-ms [500]\n"
    "    --isr-lag-ms MS         a copy silent this long leaves the in-sync set [1000] (at least 500)\n"
    "    --rebuild-after-s S     a server down this long is marked out [1800] (stored, not acted on yet)\n"
    "    --voter-replace-s S     a voter down this long is replaced by another member [600]\n"
    "    --voters N              the most voters the group has (an even number counts as one less) [5]\n"
    "    --volumes-per-server N  volumes led per server at init [16] (stored, not acted on yet)\n"
    "    --mode replicated|shared    shared-nothing copies, or shared (NFS) volumes [replicated]\n"
    "    --failover lease|attested|bmc   how a dead owner is replaced in shared mode [lease]\n"
    "    --read-barrier on|off   owners answer reads only behind a fenced write [on]\n"
    "    --lease-s S             the lease of a shared volume [10]\n"
    "    --lease-ms MS           a replicated volume's leader read lease [2000]\n"
    "    --drift-ppm N           the clock drift every lease allows for [500]\n"
    "    --unanswered-ms MS      a copy kept in sync without answering a promotion is dropped after this [1000]\n"
    "    --commit-interval-ms MS the commit point reaches the copies within this [5]\n"
    "    --repl-retain-mb MB     log kept for a copy that fell behind, at most [4096]\n"
    "    --repl-retain-s S       and for at most this long [1800]\n"
    "    --idle-seal-ms MS       an idle leader closes its log segment after this [1000] (at least 100)\n"
    "    --rebuild-mb-s MB       a snapshot's send rate per link [200]\n"
    "    --rebuild-max N         snapshots sent and received per server at once [2] (at most 16)\n"
    "    --transfer-wait-ms MS   a leader transfer's drain, at most [2000] (100 to 60000)\n"
    "    --leader-balance-s S    leadership goes back to a volume's first server once it has been in sync this\n"
    "                            long [0: off] (at most 86400)\n"
    "    --opening-hold-s S      extra hold from OUT while a server reports opening [3600] (0 to 86400)\n"
    "    --failstop-out-s S      fast path to OUT after a fail-stop beat or replica fault [60]\n"
    "    --out-guard-pct N       mass-OUT guard threshold, % of non-OUT members down [25] (1 to 100)\n"
    "    --out-guard-hold-s S    upper bound of the mass-OUT guard before OUT proceeds [7200] (1 to 86400)\n"
    "    --repl-retain-down-gb GB  per-server WAL retention budget for down or held members [64]\n"
    "    --young-high-pct N      data dir fill % at which a member reports FULL [90] (10 to 99, > --young-move-pct)\n"
    "    --balance-mb-s MB       balancer move rate, MB/s [0: = rebuild-mb-s]\n"
    "    --rebuild-concurrency N EC objects filled in flight per server [4] (1 to 64)\n"
    "    --scrub-days N          scrub every chunk every N days [14] (1 to 365)\n"
    "    --scrub-mb-s MB         scrub pace per disk, MB/s [50]\n"
    "    --scrub-out-count N     damaged chunks per store per UTC day before OUT [8]\n"
    "    --log-on-hdd on|off     allow log replicas on HDD-only members [off]\n"
    "    --young-warn-pct N      fast disk fill % warning alert [75] (1 to 98, <= move < high)\n"
    "    --young-move-pct N      fast disk fill % move-off mark [80] (1 to 98, >= warn, < high)\n"
    "    --disk-stall-s S        disk probe stall before DOWN, s [10] (1 to 3600)\n"
    "    --balance on|off        automatic balancer after node add, drain, and rebuilds [on]\n"
    "  Live operational settings can be changed on a running cluster with `tsdb cluster settings set` (`help settings`);\n"
    "  init-only settings (replication, min_isr, voters, lease/fence/heartbeat/commit timing, failover, read_barrier)\n"
    "  stay fixed for the life of the cluster.\n";

static const char help_secret[] =
    "usage: tsdb cluster secret FILE\n"
    "\n"
    "  Generate a new cluster secret (32 random bytes as hex, mode 0600) in FILE.\n"
    "  Never overwrites an existing file. Copy it securely to every server for tsdbd --cluster-secret-file.\n"
    "  Exit codes: 0 ok, 1 failed, 2 usage.\n";

static const char help_init[] =
    "usage: tsdb cluster init PEER --secret-file F [options]\n"
    "\n"
    "  Initialise a new cluster on PEER (a server not yet in any cluster). PEER becomes node 1 and Raft leader.\n"
    "  Optionally creates the first superuser with --superuser NAME --password-file F (password never in argv).\n"
    "  Run `tsdb cluster help` to list all init setting flags. Exit codes: 0 ok, 1 refused/failed, 2 usage.\n";

static const char help_node_add[] =
    "usage: tsdb cluster node add PEER NEW_PEER --secret-file F\n"
    "\n"
    "  Add NEW_PEER (host:port) to the cluster that PEER belongs to; follows once to the Raft leader.\n"
    "  Exit codes: 0 ok, 1 refused/failed, 2 usage.\n";

static const char help_node_hold[] =
    "usage: tsdb cluster node hold PEER NODE (--for DUR | --release) --secret-file F\n"
    "\n"
    "  Hold NODE against automatic OUT for DUR (e.g. 600s, 30m, 2h, 1d; max 1 day), or --release an active hold.\n"
    "  Exit codes: 0 ok, 1 refused/failed, 2 usage.\n";

static const char help_node_out[] =
    "usage: tsdb cluster node out PEER NODE --secret-file F\n"
    "\n"
    "  Mark NODE out immediately so its log replicas and stripe positions rebuild elsewhere.\n"
    "  Exit codes: 0 ok, 1 refused/failed, 2 usage.\n";

static const char help_node_drain[] =
    "usage: tsdb cluster node drain PEER NODE [--cancel] --secret-file F\n"
    "\n"
    "  Mark NODE draining to move every log replica and stripe position off it before automatic OUT.\n"
    "  --cancel returns a live draining node to UP. Exit codes: 0 ok, 1 refused/failed, 2 usage.\n";

static const char help_node_replace[] =
    "usage: tsdb cluster node replace PEER OLD (NEW | --cancel) --secret-file F\n"
    "\n"
    "  Move every log replica and stripe position of OLD directly onto NEW, holding OLD until empty.\n"
    "  --cancel clears an active replace and releases OLD's hold. Exit codes: 0 ok, 1 refused/failed, 2 usage.\n";

static const char help_node_destroyed[] =
    "usage: tsdb cluster node destroyed PEER NODE --secret-file F\n"
    "\n"
    "  Declare an OUT node permanently destroyed (irreversible; > M destroyed stripe holders mark an EC volume LOST).\n"
    "  Exit codes: 0 ok, 1 refused/failed, 2 usage.\n";

static const char help_node_prepare[] =
    "usage: tsdb cluster node prepare PEER NODE --to FILE [--for DUR] --secret-file F\n"
    "       tsdb cluster node prepare PEER NODE --cancel --secret-file F\n"
    "\n"
    "  Prepare NODE for a rolling upgrade or restart (one server at a time).\n"
    "  Runs FILE --compat first; if the compat triple differs, refuses with exit 3 and holds nothing.\n"
    "  Refuses if target level < cluster version, another node is prepared, any volume NODE is in would drop\n"
    "  below margin 1 without NODE, or NODE is a metadata voter and the other voters would not be a majority.\n"
    "  `tsdb cluster upgrade status` shows READY only while that still holds: a replica or voter that dies after\n"
    "  the prepare takes READY back (\"not safe\"; run node prepare again for the reason). Holds NODE from automatic OUT for DUR (default 30m, max 1d), drains its volume\n"
    "  leaderships and Raft leadership, and ends automatically once NODE restarts and rejoins every ISR and stripe\n"
    "  group, on --cancel, or upon expiry. Exit codes: 0 ok, 1 refused/failed, 2 usage, 3 maintenance window needed.\n";

static const char help_disk_out[] =
    "usage: tsdb cluster disk out PEER NODE STORE --secret-file F\n"
    "\n"
    "  Mark store STORE (32 hex chars) on NODE out immediately. Readable chunk stores drain locally onto sibling\n"
    "  capacity stores (0 peer decode bytes); failed/down stores rebuild onto sibling capacity stores or other nodes.\n"
    "  Exit codes: 0 ok, 1 refused/failed, 2 usage.\n";

static const char help_disk_replace[] =
    "usage: tsdb cluster disk replace PEER NODE STORE [--force] --secret-file F\n"
    "\n"
    "  Wait until a readable store that `disk out` is emptying has finished (the node logs `local drain of OUT store\n"
    "  ... complete; store retired`): destroying it earlier loses the chunks that are not copied yet, one margin of\n"
    "  every object on it. The command refuses an OUT store that is still draining; --force destroys it anyway.\n"
    "  Mark an OUT or DOWN store STORE (32 hex chars) on NODE destroyed so a newly initialised disk at that path\n"
    "  is adopted and takes its uses. A running tsdbd adopts a disk only at the same configured --disk path;\n"
    "  a replacement with another path (a /dev/disk/by-id name holds the drive's serial) is put in service by\n"
    "  changing that --disk entry (storage.disks) and restarting tsdbd. Exit codes: 0 ok, 1 refused/failed, 2 usage.\n";

static const char help_disk_class[] =
    "usage: tsdb cluster disk class PEER NODE STORE (nvme | ssd | hdd) --secret-file F\n"
    "\n"
    "  Change store STORE's recorded class on NODE and drain/move data that no longer belongs on that class.\n"
    "  Exit codes: 0 ok, 1 refused/failed, 2 usage.\n";

static const char help_volume_add[] =
    "usage: tsdb cluster volume add PEER NAME [--replicas N | --redundancy ec=K+M|replicas=N] --secret-file F\n"
    "\n"
    "  Create a replicated or erasure-coded volume named NAME. K is 1..16, M is 1..4.\n"
    "  Exit codes: 0 ok, 1 refused/failed, 2 usage.\n";

static const char help_volume_gc_resume[] =
    "usage: tsdb cluster volume gc resume PEER VOLUME --secret-file F\n"
    "\n"
    "  Resume orphan chunk collection on erasure-coded VOLUME (name or number) after force-leader or restore.\n"
    "  Exit codes: 0 ok, 1 refused/failed, 2 usage.\n";

static const char help_volume_salvage[] =
    "usage: tsdb cluster volume salvage PEER VOLUME [--force] [--from-backup DIR [--cluster-uuid UUID]] --secret-file F\n"
    "\n"
    "  Drop permanently lost settled .ec objects (fewer than K positions not on destroyed members) on VOLUME\n"
    "  (name or number) by committing MK_DROP_OBJ, keeping young data and surviving settled objects intact.\n"
    "  With --from-backup DIR, for each confirmed-lost object (fewer than K' good chunks), finds the newest\n"
    "  complete verified backup in DIR holding that oid, re-encodes it at VOLUME's live geometry and epoch,\n"
    "  puts it back across the stripe group, and drops only lost objects no backup holds; healthy objects\n"
    "  are never touched. Prints counts of restored, dropped, and untouched objects plus each restored\n"
    "  partition's backup position P after which rows written to it are gone.\n"
    "  Refuses while an OUT stripe holder may still return unless --force is given.\n"
    "  If the whole log group was destroyed, prints how many log positions above the last settled object\n"
    "  cannot be accounted for.\n"
    "  Exit codes: 0 ok, 1 refused/failed, 2 usage.\n";

static const char help_volume_force_leader[] =
    "usage: tsdb cluster volume force-leader PEER VOLUME NODE --secret-file F\n"
    "\n"
    "  Unclean failover: when no ISR member of VOLUME is UP, promote replica NODE to leader.\n"
    "  Exit codes: 0 ok, 1 refused/failed, 2 usage.\n";

static const char help_volume_transfer[] =
    "usage: tsdb cluster volume transfer PEER VOLUME NODE --secret-file F\n"
    "\n"
    "  Planned leadership transfer of VOLUME to in-sync replica NODE.\n"
    "  Exit codes: 0 ok, 1 refused/failed, 2 usage.\n";

static const char help_volume_move[] =
    "usage: tsdb cluster volume move PEER VOLUME --log --from A --to B [--cancel [--force]] --secret-file F\n"
    "       tsdb cluster volume move PEER VOLUME --pos P --to B --secret-file F\n"
    "\n"
    "  Move a log replica (--log --from A --to B [--cancel]) or an EC stripe position (--pos P --to B).\n"
    "  A cancel waits while the volume would have too few copies in sync for writes without the new one;\n"
    "  --cancel --force ends it all the same (writes are refused until a lost copy has been replaced).\n"
    "  Exit codes: 0 ok, 1 refused/failed, 2 usage.\n";

static const char help_volume_redundancy[] =
    "usage: tsdb cluster volume redundancy PEER VOLUME (ec=K+M | replicas=N) --secret-file F\n"
    "       tsdb cluster volume redundancy PEER VOLUME --cancel --secret-file F\n"
    "\n"
    "  Start or cancel an online redundancy conversion of VOLUME (name or number) between replicated and EC\n"
    "  geometries (K 1..16, M 1..4). Returns immediately once committed; the Raft leader drives the conversion\n"
    "  through grow, record, reencode (or unsettle), drop, and shrink. Track progress via `status volume VOLUME`.\n"
    "  --cancel stops a conversion before the drop phase (refused once old positions are being dropped).\n"
    "  Exit codes: 0 ok, 1 refused/failed, 2 usage.\n";

static const char help_replica_reset[] =
    "usage: tsdb cluster replica reset PEER VOLUME NODE --secret-file F\n"
    "\n"
    "  Give non-leader, non-ISR replica NODE of VOLUME a fresh identity and rebuild it from a snapshot.\n"
    "  Exit codes: 0 ok, 1 refused/failed, 2 usage.\n";

static const char help_status[] =
    "usage: tsdb cluster status PEER [--tree|-t | --json] --secret-file F\n"
    "       tsdb cluster status volumes [--json] PEER --secret-file F\n"
    "       tsdb cluster status volume V [--json] PEER --secret-file F\n"
    "       tsdb cluster status disks [--json] PEER --secret-file F\n"
    "\n"
    "  Views (`--json` or `--tree`/`-t` may appear before or after the peer):\n"
    "    status            summary: node, cluster, quorum, settings, guard, health, members, volumes/users counts\n"
    "    status --tree     zpool-style indented tree of cluster state, nodes, disks, volumes, and errors\n"
    "    status volumes    per-volume table: leader, epoch, ISR, young/settled margins, health, rebuild, settle\n"
    "    status volume V   detailed view of one volume (V is a volume name or number)\n"
    "    status disks      per-class disk capacity & marks table, or \"no disks reported\"\n"
    "\n"
    "  Notes:\n"
    "    young_margin      ISR size minus 1 (null for shared volumes).\n"
    "    settled_margin    EC only: whole live stripe positions minus k (excluding filling positions, taking the\n"
    "                      minimum across any active or cancelled re-encode geometry; null for non-EC volumes).\n"
    "    disk usage fields retired_bytes, index_bytes, and days_to_mark are reserved (currently null / \"-\").\n"
    "\n"
    "  Stable --json keys (numbers are JSON numbers, booleans are JSON booleans):\n"
    "    status --json:\n"
    "      top-level: view, node, cluster, quorum, settings, guard, health, members,\n"
    "                 volumes_count, users_count, transfers, moves\n"
    "      node:      id, mode, role, stale, term, leader, commit, applied, users_caught_up\n"
    "      quorum:    has_quorum, raft_leader, term, voters, learners, voters_total, voters_up, quorum_needed\n"
    "      health:    status, members_total, members_up, members_down, members_draining, members_out,\n"
    "                 members_destroyed, volumes_total, volumes_ok, volumes_degraded,\n"
    "                 volumes_unavailable, volumes_lost, warnings\n"
    "      members[]: id, state, incarnation, addr, peer, rack, power_feed, heard_ms, voter_ok, volumes_ok,\n"
    "                 core_dropped, read_barrier, role, capability, disks, down_reason, down_age_s,\n"
    "                 out_in_s, hold_left_s, replaced_by\n"
    "    status volumes --json:\n"
    "      top-level: view, cluster_uuid, leader, term, applied, volumes\n"
    "    status volume V --json:\n"
    "      top-level: view, cluster_uuid, leader, term, applied, volume\n"
    "      volume:    number, name, uuid, kind, leader, preferred, epoch, min_isr, isr, isr_version,\n"
    "                 set_version, redundancy, ec_k, ec_m, gc_suspended, mixed_class, rack_survivable,\n"
    "                 young_margin, settled_margin, settled_state, health, warnings, replicas, stripe,\n"
    "                 reports, rebuild, settle_backlog, young_scrub_age_s, conversion\n"
    "    status disks --json:\n"
    "      top-level: view, reported, chunk_fill_mark_pct, classes, disks, warnings\n"
    "      classes[]: class, disks, disks_up, disks_down, disks_out, disks_destroyed, size_bytes,\n"
    "                 young_bytes, retired_bytes, index_bytes, chunk_bytes, free_bytes, marks,\n"
    "                 young_warn_pct, young_move_pct, young_high_pct, chunk_mark_pct, days_to_mark\n"
    "      disks[]:   node, store_id, class, uses, state, size_bytes, sync_us, young_bytes, chunk_bytes\n"
    "\n"
    "  Exit codes: 0 ok, 1 refused/failed (e.g. unknown volume or connection error), 2 usage.\n";

static const char help_status_volumes[] =
    "usage: tsdb cluster status volumes [--json] PEER --secret-file F\n"
    "\n"
    "  Show every volume's leader, epoch, ISR, young and settled margins, health, rebuild progress and settle backlog.\n"
    "  --json top-level keys: view, cluster_uuid, leader, term, applied, volumes.\n"
    "  Each volumes[] object has: number, name, uuid, kind, leader, preferred, epoch, min_isr, isr, isr_version,\n"
    "  set_version, redundancy, ec_k, ec_m, gc_suspended, mixed_class, rack_survivable, young_margin,\n"
    "  settled_margin, settled_state, health, warnings, replicas, stripe, reports, rebuild, settle_backlog,\n"
    "  young_scrub_age_s. Exit codes: 0 ok, 1 failed, 2 usage.\n";

static const char help_status_volume[] =
    "usage: tsdb cluster status volume V [--json] PEER --secret-file F\n"
    "\n"
    "  Show detailed status for volume V (exact volume name, else numeric volume number).\n"
    "  --json top-level keys: view, cluster_uuid, leader, term, applied, volume.\n"
    "  The volume object has: number, name, uuid, kind, leader, preferred, epoch, min_isr, isr, isr_version,\n"
    "  set_version, redundancy, ec_k, ec_m, gc_suspended, mixed_class, rack_survivable, young_margin,\n"
    "  settled_margin, settled_state, health, warnings, replicas, stripe, reports, rebuild, settle_backlog,\n"
    "  young_scrub_age_s. Exit codes: 0 ok, 1 unknown volume or failed, 2 usage.\n";

static const char help_status_disks[] =
    "usage: tsdb cluster status disks [--json] PEER --secret-file F\n"
    "\n"
    "  Show per-class disk capacity, usage by tier and marks, or \"no disks reported\" if none.\n"
    "  --json top-level keys: view, reported, chunk_fill_mark_pct, classes, disks, warnings.\n"
    "  classes[] keys: class, disks, disks_up, disks_down, disks_out, disks_destroyed, size_bytes, young_bytes,\n"
    "  retired_bytes, index_bytes, chunk_bytes, free_bytes, marks, young_warn_pct, young_move_pct,\n"
    "  young_high_pct, chunk_mark_pct, days_to_mark (retired_bytes, index_bytes, days_to_mark are reserved/null).\n"
    "  disks[] keys: node, store_id, class, uses, state, size_bytes, sync_us, young_bytes, chunk_bytes.\n"
    "  Exit codes: 0 ok, 1 failed, 2 usage.\n";

static const char help_settings_show[] =
    "usage: tsdb cluster settings show [--json] PEER --secret-file F\n"
    "\n"
    "  Show all cluster settings, their current values, settings_version, and whether each key is live or init-only.\n"
    "  --json top-level keys: view, cluster_uuid, settings_version, settings, live_keys, init_only_keys.\n"
    "  Exit codes: 0 ok, 1 failed (e.g. uninitialised or connection error), 2 usage.\n";

static const char help_settings_set[] =
    "usage: tsdb cluster settings set PEER [--version N] KEY=VALUE... --secret-file F\n"
    "\n"
    "  Update one or more live cluster settings atomically in a single proposal, guarded by settings_version CAS.\n"
    "  Use --version N to assert an exact expected settings_version (default: current version read before proposing).\n"
    "  Live-changeable keys (D25): rebuild_mb_s, rebuild_max, transfer_wait_ms, leader_balance_s, repl_retain_mb,\n"
    "    repl_retain_s, repl_retain_down_gb, rebuild_after_s, opening_hold_s, failstop_out_s, out_guard_pct,\n"
    "    out_guard_hold_s, balance, balance_mb_s, rebuild_concurrency, scrub_days, scrub_mb_s, scrub_out_count,\n"
    "    log_on_hdd, young_warn_pct, young_move_pct, young_high_pct, disk_stall_s.\n"
    "  Init-only keys (refused with D25 reason): replication, min_isr, voters, heartbeat_ms, node_timeout_ms,\n"
    "    isr_lag_ms, voter_replace_s, volumes_per_server, failover, read_barrier, lease_s, lease_ms, drift_ppm,\n"
    "    unanswered_ms, commit_interval_ms, idle_seal_ms.\n"
    "  Changes take effect live on every member without restart. On concurrent modification, returns STALE (retry).\n"
    "  Exit codes: 0 ok, 1 refused or STALE, 2 usage.\n";

static const char help_upgrade_check[] =
    "usage: tsdb cluster upgrade check PEER --to FILE --secret-file F\n"
    "\n"
    "  Run `FILE --compat` (5 s timeout, no shell) and compare its compat triple (disk, meta, peer) with the\n"
    "  cluster's recorded compat triple (E37, E38, §14.1).\n"
    "  Exit codes: 0 rolling upgrade possible, 1 failed, 2 usage, 3 incompatible triple (maintenance window needed).\n";

static const char help_upgrade_status[] =
    "usage: tsdb cluster upgrade status PEER [--json] --secret-file F\n"
    "\n"
    "  Show the cluster's recorded compat triple, committed cluster version, mixed-builds duration, prepared\n"
    "  member, and per-member build, triple, max level, rules bitmask, prepared status, and last heartbeat age.\n"
    "  --json top-level keys: view, cluster_triple, cluster_version, self_level, mixed_builds, mixed_seconds,\n"
    "    prepared, members.\n"
    "  Exit codes: 0 ok, 1 failed, 2 usage.\n";

static const char help_upgrade_finish[] =
    "usage: tsdb cluster upgrade finish PEER [--without NODE]... --secret-file F\n"
    "\n"
    "  Raise the cluster version via META_OP_CLUSTER_VERSION once every non-OUT / non-DESTROYED member has\n"
    "  reported max_level >= target in HBS_BUILD from its current incarnation (E37).\n"
    "  --without NODE (repeatable): skip a DOWN member (refused for UP or unknown members).\n"
    "  Exit codes: 0 ok, 1 refused or failed, 2 usage.\n";

static const char help_backup[] =
    "usage: tsdb cluster backup PEER --to DIR [--volumes L] [--wait S] --secret-file F\n"
    "\n"
    "  Start a physical, incremental cluster backup into target directory DIR and poll until BACKUP_DONE commits.\n"
    "  --volumes L  comma-separated volume numbers or names (default: all volumes). A backup of some volumes is\n"
    "               partial: restore-data takes it only with --id, and leaves the other volumes out.\n"
    "  --wait S     seconds to wait for a leaderless volume before aborting [3600].\n"
    "  The command waits as long as the Raft leader keeps answering (a large first backup takes hours); it gives\n"
    "  up only after 300 s without an answer, and then the backup may still be running: see `backup status`.\n"
    "  Exit codes: 0 complete (BACKUP_DONE), 1 refused/aborted/failed/no answer, 2 usage.\n";

static const char help_backup_status[] =
    "usage: tsdb cluster backup status PEER --secret-file F\n"
    "\n"
    "  Show the running backup (its directory, each volume's state, node, attempts and bytes copied) or, when none\n"
    "  runs, the last complete or aborted one. Asks the Raft leader.\n"
    "  Exit codes: 0 ok, 1 failed, 2 usage.\n";

static const char help_backup_abort[] =
    "usage: tsdb cluster backup abort PEER --secret-file F\n"
    "\n"
    "  Abort the running backup: its volume pins are released (garbage collection resumes) and a new backup may start.\n"
    "  Needed when every worker hangs on the target, where no leader change replaces them.\n"
    "  Refused (\"being finished\") once every volume is copied: the backup's MANIFEST is under way then.\n"
    "  Exit codes: 0 aborted (committed), 1 no backup runs or failed, 2 usage.\n";

static const char help_backup_list[] =
    "usage: tsdb cluster backup list DIR [--cluster-uuid UUID]\n"
    "\n"
    "  List backups stored under target directory DIR offline (no running cluster needed).\n"
    "  Exit codes: 0 ok, 1 failed, 2 usage.\n";

static const char help_backup_verify[] =
    "usage: tsdb cluster backup verify DIR [ID] [--cluster-uuid UUID]\n"
    "\n"
    "  Verify backup ID (or the newest complete backup if ID is omitted) offline: TARGET, MANIFEST, the metadata snapshot,\n"
    "  every v<N>.man, and every referenced file and decoded .part checksum.\n"
    "  Exit codes: 0 valid, 1 corrupt/missing/failed, 2 usage.\n";

static const char help_backup_delete[] =
    "usage: tsdb cluster backup delete DIR ID [--cluster-uuid UUID]\n"
    "\n"
    "  Delete backup ID from DIR and mark-and-sweep unreferenced files and objects under target LOCK.\n"
    "  Exit codes: 0 deleted, 1 failed, 2 usage.\n";

static const char help_backup_export[] =
    "usage: tsdb cluster backup export DIR [--cluster-uuid UUID] [--id ID] [--volumes L] -o FILE\n"
    "                                  [--force] [--zstd-level N]\n"
    "\n"
    "  Verify an offline cluster backup in DIR (via bks_verify) and export its volumes into a portable TSDBDUMP\n"
    "  stream without a running cluster. Refuses corrupt, incomplete, or format/snapshot-version-mismatched backups\n"
    "  before writing anything. Defaults to the newest complete backup ID when --id is omitted.\n"
    "  Use -o - (or omit -o) to write to stdout (pipes only). Exit codes: 0 ok, 1 refused/failed, 2 usage.\n";

static const char help_user[] =
    "usage: tsdb cluster user add|passwd|drop|grant|revoke|list|import PEER ... --secret-file F\n"
    "\n"
    "  Manage cluster-wide users and grants kept in the metadata group. Run `tsdb cluster user` for subcommand usage.\n";

static const char help_create[] =
    "usage: tsdb cluster create [-n|--dry-run] [-o KEY=VALUE]... [--volume NAME]...\n"
    "           [--superuser NAME --password-file F] [--voters N] [--mode replicated|shared]\n"
    "           [--wait S] --secret-file F [REDUNDANCY] NODE1 [NODE2 ...]\n"
    "\n"
    "  zpool-style one-shot cluster creation across already-running tsdbd nodes:\n"
    "    1. Initialises NODE1 as node 1 (with any -o KEY=VALUE properties and optional --superuser).\n"
    "    2. Joins NODE2..NODEk to the cluster.\n"
    "    3. Waits up to --wait S (default 15, max 300) for Raft quorum and all nodes UP (and chunk stores UP if EC).\n"
    "    4. Creates each --volume NAME using REDUNDANCY (or cluster default replication).\n"
    "    5. Prints the resulting `status --tree` view.\n"
    "\n"
    "  REDUNDANCY aliases (optional leading token before NODE1):\n"
    "    mirror                 replicas=3 (or replicas=2 with 2 nodes)\n"
    "    replicasN, replicas=N  replicated volume with N copies (requires >= N nodes)\n"
    "    raidz, raidz1          ec=4+1 (requires >= 5 nodes)\n"
    "    raidz2, ec4+2, ec=4+2  ec=4+2 (requires >= 6 nodes)\n"
    "    raidz3, ec4+3, ec=4+3  ec=4+3 (requires >= 7 nodes)\n"
    "    ecK+M, ec=K+M          erasure-coded K data + M parity (K 1..16, M 1..4; requires >= K+M nodes)\n"
    "\n"
    "  -n, --dry-run            validate topology and properties and print the plan without contacting any node.\n"
    "  -o KEY=VALUE             set any cluster init/live property (repeatable; e.g. -o rebuild_mb_s=300).\n"
    "  Exit codes: 0 ok, 1 refused/failed, 2 usage.\n";

static const char help_add[] =
    "usage: tsdb cluster add PEER NEW_PEER [NEW_PEER ...] --secret-file F\n"
    "\n"
    "  zpool-style batch node join: add one or more running tsdbd peers (host:port) to the cluster PEER belongs to.\n"
    "  Follows automatically to the Raft leader. Exit codes: 0 ok, 1 refused/failed, 2 usage.\n";

static const char help_list[] =
    "usage: tsdb cluster list PEER [-H] [--json] --secret-file F\n"
    "\n"
    "  zpool-style single-line summary of cluster UUID, nodes, disks, volumes, capacity, and overall health\n"
    "  (ONLINE, DEGRADED, FAULTED, or UNAVAIL).\n"
    "  -H      scripted mode: omit header and separate columns with tabs.\n"
    "  --json  emit machine-readable JSON (view, cluster_uuid, health, health_detail, nodes_up, nodes_total,\n"
    "          disks_up, disks_total, volumes_ok, volumes_total, size_bytes, alloc_bytes, free_bytes, cap_pct).\n"
    "  Exit codes: 0 ok, 1 failed, 2 usage.\n";

static const char help_offline[] =
    "usage: tsdb cluster offline PEER NODE [--for DUR | --drain | --out] --secret-file F\n"
    "\n"
    "  Take NODE offline for maintenance (zpool offline style):\n"
    "    (default)  hold NODE against automatic OUT for 30m (safe short maintenance).\n"
    "    --for DUR  hold NODE against automatic OUT for DUR (e.g. 15m, 2h, 1d; max 1d).\n"
    "    --drain    drain all log replicas and stripe positions off NODE before automatic OUT.\n"
    "    --out      mark NODE out immediately so its data rebuilds elsewhere.\n"
    "  Exit codes: 0 ok, 1 refused/failed, 2 usage.\n";

static const char help_online[] =
    "usage: tsdb cluster online PEER NODE --secret-file F\n"
    "\n"
    "  Bring a held or draining NODE back online (cancels an active drain, or releases an active hold).\n"
    "  Exit codes: 0 ok, 1 refused/failed, 2 usage.\n";

static const char help_replace[] =
    "usage: tsdb cluster replace PEER OLD NEW --secret-file F\n"
    "       tsdb cluster replace PEER OLD --cancel --secret-file F\n"
    "       tsdb cluster replace PEER NODE STORE [--force] --secret-file F\n"
    "\n"
    "  zpool-style unified replacement for nodes and disks:\n"
    "    OLD NEW      move all log replicas and stripe positions of OLD directly onto NEW (`node replace`).\n"
    "    OLD --cancel cancel an in-progress node replacement (`node replace --cancel`).\n"
    "    NODE STORE   mark an OUT or DOWN disk store (32 hex chars) on NODE destroyed for adoption (`disk replace`);\n"
    "                 refused while the store still drains its chunks, unless --force.\n"
    "                 A running tsdbd adopts the new disk only at the same --disk path; with another path, change the\n"
    "                 --disk entry and restart tsdbd.\n"
    "  Exit codes: 0 ok, 1 refused/failed, 2 usage.\n";

static const char help_get[] =
    "usage: tsdb cluster get PEER [all | KEY[,KEY...]] [-H] [--json] --secret-file F\n"
    "\n"
    "  zpool-style property query: print all cluster properties or only the named KEY(s) (comma- or space-separated)\n"
    "  with their current VALUE and SOURCE (live or init-only).\n"
    "  -H      scripted mode: omit header and separate columns with tabs.\n"
    "  --json  emit machine-readable JSON (view, cluster_uuid, settings_version, properties).\n"
    "  Exit codes: 0 ok, 1 failed, 2 usage.\n";

static const char help_set[] =
    "usage: tsdb cluster set PEER [--version N] KEY=VALUE [KEY=VALUE ...] --secret-file F\n"
    "\n"
    "  zpool-style alias for `tsdb cluster settings set`: update one or more live cluster properties atomically.\n"
    "  Run `tsdb cluster help settings set` for the full list of live vs init-only keys.\n"
    "  Exit codes: 0 ok, 1 refused or STALE, 2 usage.\n";

static int cl_usage(void)
{
    fputs(cl_help, stderr);
    return 2;
}

/* ------------------------------------------------------------------ parsing & formatting helpers */

static int num(const char *flag, const char *s, uint32_t *out)
{
    char *end;
    if (!s || !*s || !isdigit((unsigned char)*s)) {
        fprintf(stderr, "tsdb cluster: %s %s: expected a whole number above 0\n", flag, s ? s : "");
        return -1;
    }
    unsigned long v = strtoul(s, &end, 10);
    if (*end || v == 0 || v > 0x7fffffff) {
        fprintf(stderr, "tsdb cluster: %s %s: expected a whole number above 0\n", flag, s);
        return -1;
    }
    *out = (uint32_t)v;
    return 0;
}

/* Duration in seconds (plain integer, or suffix s/m/h/d), bounded to 1 .. max_s (D3, D22). */
static int dur_s(const char *flag, const char *s, uint32_t max_s, uint32_t *out)
{
    char *end;
    if (!s || !*s || !isdigit((unsigned char)*s)) {
        fprintf(stderr, "tsdb cluster: %s %s: expected a duration (e.g. 600s, 10m, 1h)\n", flag, s ? s : "");
        return -1;
    }
    unsigned long v = strtoul(s, &end, 10);
    unsigned long mult = 1;
    if (end == s) {
        fprintf(stderr, "tsdb cluster: %s %s: expected a duration (e.g. 600s, 10m, 1h)\n", flag, s);
        return -1;
    }
    if (*end) {
        if (end[1] != '\0') {
            fprintf(stderr, "tsdb cluster: %s %s: unknown unit (use s, m, h or d)\n", flag, s);
            return -1;
        }
        if (*end == 's')
            mult = 1;
        else if (*end == 'm')
            mult = 60;
        else if (*end == 'h')
            mult = 3600;
        else if (*end == 'd')
            mult = 86400;
        else {
            fprintf(stderr, "tsdb cluster: %s %s: unknown unit (use s, m, h or d)\n", flag, s);
            return -1;
        }
    }
    if (v == 0 || v > (unsigned long)max_s / mult) {
        fprintf(stderr, "tsdb cluster: %s %s: expected 1 s to %" PRIu32 " s\n", flag, s, max_s);
        return -1;
    }
    *out = (uint32_t)(v * mult);
    return 0;
}

static void hex16(const uint8_t in[16], char out[33])
{
    static const char hx[] = "0123456789abcdef";
    for (int i = 0; i < 16; i++) {
        out[2 * i] = hx[in[i] >> 4];
        out[2 * i + 1] = hx[in[i] & 0xf];
    }
    out[32] = '\0';
}

static int parse_hex16(const char *s, uint8_t out[16])
{
    if (!s || strlen(s) != 32)
        return -1;
    for (int i = 0; i < 16; i++) {
        unsigned hi, lo;
        char c0 = s[2 * i], c1 = s[2 * i + 1];
        if (c0 >= '0' && c0 <= '9')
            hi = (unsigned)(c0 - '0');
        else if (c0 >= 'a' && c0 <= 'f')
            hi = (unsigned)(c0 - 'a' + 10);
        else if (c0 >= 'A' && c0 <= 'F')
            hi = (unsigned)(c0 - 'A' + 10);
        else
            return -1;
        if (c1 >= '0' && c1 <= '9')
            lo = (unsigned)(c1 - '0');
        else if (c1 >= 'a' && c1 <= 'f')
            lo = (unsigned)(c1 - 'a' + 10);
        else if (c1 >= 'A' && c1 <= 'F')
            lo = (unsigned)(c1 - 'A' + 10);
        else
            return -1;
        out[i] = (uint8_t)((hi << 4) | lo);
    }
    return 0;
}

static void json_str(FILE *f, const char *s)
{
    fputc('"', f);
    for (const unsigned char *p = (const unsigned char *)(s ? s : ""); *p; p++) {
        switch (*p) {
        case '"': fputs("\\\"", f); break;
        case '\\': fputs("\\\\", f); break;
        case '\b': fputs("\\b", f); break;
        case '\f': fputs("\\f", f); break;
        case '\n': fputs("\\n", f); break;
        case '\r': fputs("\\r", f); break;
        case '\t': fputs("\\t", f); break;
        default:
            if (*p < 0x20)
                fprintf(f, "\\u%04x", (unsigned)*p);
            else
                fputc(*p, f);
            break;
        }
    }
    fputc('"', f);
}

static void json_str_or_null(FILE *f, const char *s)
{
    if (!s || !*s)
        fputs("null", f);
    else
        json_str(f, s);
}

static void fmt_bytes(uint64_t b, char *buf, size_t cap)
{
    if (b == 0) {
        snprintf(buf, cap, "0");
        return;
    }
    if (b < 1000) {
        snprintf(buf, cap, "%u B", (unsigned)b);
        return;
    }
    static const char *const units[] = {"B", "KB", "MB", "GB", "TB", "PB"};
    double v = (double)b;
    int u = 0;
    while (v >= 1000.0 && u < 5) {
        v /= 1000.0;
        u++;
    }
    if (v >= 100.0)
        snprintf(buf, cap, "%.0f %s", v, units[u]);
    else if (v >= 10.0)
        snprintf(buf, cap, "%.1f %s", v, units[u]);
    else
        snprintf(buf, cap, "%.2f %s", v, units[u]);
}

static const char *role_name(int r)
{
    static const char *const n[] = {"follower", "pre-candidate", "candidate", "leader"};
    return r >= 0 && r < 4 ? n[r] : "?";
}

static const char *vol_report_role_name(uint8_t r)
{
    return r == CL_ROLE_OWNER       ? "owner"
           : r == CL_ROLE_RELEASING ? "releasing"
           : r == CL_ROLE_PROMOTING ? "promoting"
                                    : "none";
}

static const char *vol_report_health_name(uint8_t h)
{
    return h == CL_HEALTH_OK             ? "ok"
           : h == CL_HEALTH_LOCAL_FAULT  ? "local-fault"
           : h == CL_HEALTH_DOMAIN_FAULT ? "domain-fault"
           : h == CL_HEALTH_DAMAGED      ? "damaged"
           : h == CL_HEALTH_RECOVERING   ? "recovering"
                                         : "unknown";
}

static uint64_t status_add_sat(uint64_t a, uint64_t b)
{
    return b > UINT64_MAX - a ? UINT64_MAX : a + b;
}

static uint64_t status_now_ms(const struct cluster_status *st)
{
    if (st->wall_ms)
        return st->wall_ms;
    struct timespec ts;
    if (clock_gettime(CLOCK_REALTIME, &ts) == 0)
        return (uint64_t)ts.tv_sec * 1000ull + (uint64_t)ts.tv_nsec / 1000000ull;
    return 0;
}

static const struct cluster_heard *find_heard(const struct cluster_status *st, uint32_t id)
{
    for (uint32_t j = 0; j < st->nheard; j++)
        if (st->heard[j].id == id)
            return &st->heard[j];
    return NULL;
}

/* ------------------------------------------------------------------ shared status analysis */

struct cl_quorum_info {
    uint32_t raft_leader;
    uint64_t term;
    int has_quorum;
    uint32_t nvoters, nlearners;
    uint32_t voters[64], learners[64];
    uint32_t voters_up;
    uint32_t quorum_needed;
};

static void compute_quorum(const struct cluster_status *st, const struct meta_state *m, int have_meta,
                           struct cl_quorum_info *out)
{
    memset(out, 0, sizeof *out);
    out->raft_leader = st->leader;
    out->term = st->term;
    if (!have_meta || !m->config_len)
        return;
    raft_config cfg = {0};
    if (!raft_config_decode(m->config, m->config_len, &cfg))
        return;
    for (uint32_t i = 0; i < cfg.n; i++) {
        if (cfg.m[i].learner) {
            if (out->nlearners < 64)
                out->learners[out->nlearners++] = cfg.m[i].id;
        } else {
            if (out->nvoters < 64)
                out->voters[out->nvoters++] = cfg.m[i].id;
            const struct meta_member *mb = meta_member(m, cfg.m[i].id);
            if (mb && (mb->state == META_UP || mb->state == META_DRAINING))
                out->voters_up++;
        }
    }
    out->quorum_needed = out->nvoters ? (out->nvoters / 2u) + 1u : 0u;
    out->has_quorum = (!st->stale && st->leader != 0 && out->nvoters > 0 && out->voters_up >= out->quorum_needed);
}

struct cl_vol_view {
    int young_margin;
    int young_na;
    int settled_margin;
    int settled_na;
    const char *settled_state; /* "none", "ok", "unavailable", "lost" */
    const char *health;        /* "ok", "degraded", "damaged", "unavailable", "lost" */
    int mixed_class;
    int rack_survivable;
    int rebuild_active;
    int rebuild_stalled;
    uint64_t rebuild_bytes_done;
    uint64_t rebuild_bytes_total;
    uint32_t nrebuild_entries;
    uint32_t nfills_active;
    uint32_t settle_keys_waiting;
    uint64_t settle_oldest_wait_s;
    uint64_t young_scrub_age_s;
    uint32_t nwarnings;
    const char *warnings[8];
    int conv_active;
    int conv_old_known;
    uint64_t conv_old_objs;
};

static void add_warn(struct cl_vol_view *vv, const char *w)
{
    for (uint32_t i = 0; i < vv->nwarnings; i++)
        if (strcmp(vv->warnings[i], w) == 0)
            return;
    if (vv->nwarnings < 8)
        vv->warnings[vv->nwarnings++] = w;
}

static void compute_vol_view(const struct cluster_status *st, const struct meta_state *m, const struct meta_volume *v,
                             struct cl_vol_view *out)
{
    memset(out, 0, sizeof *out);
    if (v->kind == META_VOL_SHARED) {
        out->young_na = 1;
        out->young_margin = 0;
    } else {
        out->young_margin = (int)v->nisr - 1;
    }
    out->rack_survivable = place_rack_survivable(m, v);
    int any_rack = 0;
    for (uint32_t i = 0; i < m->nmembers && !any_rack; i++)
        if (m->members[i].rack[0])
            any_rack = 1;
    if (any_rack && v->kind != META_VOL_SHARED && !out->rack_survivable)
        add_warn(out, "rack_not_survivable");

    int stripe_degraded = 0;
    int has_ec_geom = 0;
    uint32_t g_k[3], g_m[3];
    int ng = 0;
    if (v->nstripe > 0) {
        if (v->redundancy == META_RED_EC && v->ec_k > 0 && v->ec_m > 0) {
            g_k[ng] = v->ec_k;
            g_m[ng++] = v->ec_m;
        }
        if ((v->conv.phase == META_CONV_REENCODE || v->conv.phase == META_CONV_DROP) &&
            v->conv.orig_redundancy == META_RED_EC && v->conv.orig_k > 0 && v->conv.orig_m > 0) {
            g_k[ng] = v->conv.orig_k;
            g_m[ng++] = v->conv.orig_m;
        }
        if (v->mixed_redundancy == META_RED_EC && v->mixed_k > 0 && v->mixed_m > 0) {
            g_k[ng] = v->mixed_k;
            g_m[ng++] = v->mixed_m;
        }
        has_ec_geom = (ng > 0);
    }
    if (has_ec_geom) {
        int sm = 0;
        meta_vol_margins(m, v, NULL, NULL, &sm);
        out->settled_margin = sm;
        out->settled_na = 0;
        int is_lost = 0;
        int min_m = INT_MAX;
        for (int gi = 0; gi < ng; gi++) {
            uint32_t gw = g_k[gi] + g_m[gi];
            if (gw > v->nstripe)
                gw = v->nstripe;
            uint32_t gdest = 0;
            for (uint32_t p = 0; p < gw && p < META_STRIPE_MAX; p++) {
                const struct meta_member *mb = meta_member(m, v->stripe[p]);
                if (mb && mb->state == META_DESTROYED)
                    gdest++;
            }
            if (gdest > g_m[gi])
                is_lost = 1;
            if ((int)g_m[gi] < min_m)
                min_m = (int)g_m[gi];
        }
        for (uint32_t p = 0; p < v->nstripe && p < META_STRIPE_MAX; p++) {
            if (v->stripe_pos[p].state == META_STRIPE_FILLING) {
                out->nfills_active++;
                stripe_degraded = 1;
            }
        }
        if (is_lost)
            out->settled_state = "lost";
        else if (out->settled_margin < 0)
            out->settled_state = "unavailable";
        else
            out->settled_state = "ok";
        if (min_m != INT_MAX && out->settled_margin < min_m)
            stripe_degraded = 1;
        out->mixed_class = place_stripe_mixed_class(m, v);
        if (out->mixed_class)
            add_warn(out, "mixed_stripe_class");
        if (v->gc_suspended)
            add_warn(out, "gc_suspended");
    } else {
        out->settled_na = 1;
        out->settled_state = "none";
    }

    if (v->conv.phase != META_CONV_NONE) {
        out->conv_active = 1;
        if ((v->conv.phase == META_CONV_REENCODE || v->conv.phase == META_CONV_DROP) &&
            v->conv.new_stripe_version > 0) {
            const struct cluster_heard *lh = v->leader ? find_heard(st, v->leader) : NULL;
            for (uint32_t j = 0; lh && j < lh->nlive_objs; j++) {
                const struct cluster_live_objs_report *lo = &lh->live_objs[j];
                if (lo->volume != v->number || lo->epoch != v->epoch ||
                    lo->stripe_version < v->conv.new_stripe_version || lo->overflow)
                    continue;
                uint64_t rem = 0;
                for (uint32_t k = 0; k < lo->nsv && k < META_LIVE_SV_MAX; k++)
                    if (lo->sv[k].stripe_version < v->conv.new_stripe_version)
                        rem = status_add_sat(rem, lo->sv[k].count);
                out->conv_old_objs = rem;
                out->conv_old_known = 1;
                break;
            }
            if (!out->conv_old_known && v->live_epoch == v->epoch &&
                v->live_sv_at >= v->conv.new_stripe_version && !v->live_overflow) {
                uint64_t rem = 0;
                for (uint32_t k = 0; k < v->nlive_sv && k < META_LIVE_SV_MAX; k++)
                    if (v->live_sv[k].stripe_version < v->conv.new_stripe_version)
                        rem = status_add_sat(rem, v->live_sv[k].count);
                out->conv_old_objs = rem;
                out->conv_old_known = 1;
            }
        }
    }

    int any_damaged = 0, any_fault = 0;
    int have_leader_settle = 0;
    for (uint32_t i = 0; i < st->nheard; i++) {
        const struct cluster_heard *h = &st->heard[i];
        for (uint32_t j = 0; j < h->nvols; j++) {
            const struct cluster_vol_report *vr = &h->vols[j].v;
            if (vr->volume != v->number)
                continue;
            if (vr->health == CL_HEALTH_DAMAGED)
                any_damaged = 1;
            else if (vr->health == CL_HEALTH_LOCAL_FAULT || vr->health == CL_HEALTH_DOMAIN_FAULT)
                any_fault = 1;
        }
        for (uint32_t j = 0; j < h->nprogress_vols; j++) {
            const struct creport_vol_progress *vp = &h->progress_vols[j];
            if (vp->volume != v->number)
                continue;
            if (vp->role != CREPORT_REBUILD_NONE) {
                out->rebuild_active = 1;
                if (vp->stalled)
                    out->rebuild_stalled = 1;
                out->rebuild_bytes_done = status_add_sat(out->rebuild_bytes_done, vp->bytes_done);
                out->rebuild_bytes_total = status_add_sat(out->rebuild_bytes_total, vp->bytes_total);
                out->nrebuild_entries++;
            }
            if (h->id == v->leader) {
                out->settle_keys_waiting = vp->settle_keys_waiting;
                out->settle_oldest_wait_s = vp->settle_oldest_wait_s;
                have_leader_settle = 1;
            } else if (!have_leader_settle) {
                if (vp->settle_keys_waiting > out->settle_keys_waiting)
                    out->settle_keys_waiting = vp->settle_keys_waiting;
                if (vp->settle_oldest_wait_s > out->settle_oldest_wait_s)
                    out->settle_oldest_wait_s = vp->settle_oldest_wait_s;
            }
            if (vp->young_scrub_age_s > out->young_scrub_age_s)
                out->young_scrub_age_s = vp->young_scrub_age_s;
        }
    }
    if (out->nfills_active > 0)
        out->rebuild_active = 1;
    if (out->rebuild_stalled)
        add_warn(out, "rebuild_stalled");
    if (any_damaged)
        add_warn(out, "replica_damaged");
    if (any_fault)
        add_warn(out, "replica_fault");

    const struct meta_member *lmb = v->leader ? meta_member(m, v->leader) : NULL;
    int leader_live = lmb && (lmb->state == META_UP || lmb->state == META_DRAINING);
    int young_unav = !leader_live || (v->kind != META_VOL_SHARED && (v->nisr == 0 || v->nisr < v->min_isr));
    uint32_t nfull_rep = 0;
    for (uint32_t k = 0; k < v->nrep; k++)
        if (!v->rep[k].learner)
            nfull_rep++;
    int isr_degraded = (v->kind != META_VOL_SHARED && v->nisr < nfull_rep);
    if (isr_degraded)
        add_warn(out, "isr_degraded");
    if (stripe_degraded)
        add_warn(out, "stripe_degraded");

    if (strcmp(out->settled_state, "lost") == 0)
        out->health = "lost";
    else if (young_unav || strcmp(out->settled_state, "unavailable") == 0)
        out->health = "unavailable";
    else if (any_damaged)
        out->health = "damaged";
    else if (any_fault || isr_degraded || stripe_degraded || v->gc_suspended)
        out->health = "degraded";
    else
        out->health = "ok";
}

/* ---- Disks collection & §15.4 per-class aggregation ---- */

struct cl_disk_item {
    uint32_t node;
    uint8_t store_id[16];
    uint8_t disk_class; /* enum meta_disk_class */
    uint8_t uses;       /* enum meta_disk_uses */
    uint8_t state;      /* enum meta_store_state */
    uint8_t from_meta;  /* 1 when registered in metadata (authoritative for class/uses/state) */
    uint8_t have_usage;
    uint64_t size_bytes;
    uint64_t sync_us;
    uint64_t young_bytes;
    uint64_t chunk_bytes;
    uint64_t retained_bytes;
    uint64_t retired_bytes;
    uint64_t local_bytes;
    uint64_t index_bytes;
    uint8_t have_iostat;
    uint64_t read_ops;
    uint64_t write_ops;
    uint64_t sync_ops;
    uint64_t read_bytes;
    uint64_t write_bytes;
    uint64_t read_wait_ns;
    uint64_t write_wait_ns;
    uint64_t sync_wait_ns;
    uint32_t active_reads;
    uint32_t active_writes;
    uint32_t queued_reads;
    uint32_t queued_writes;
};

struct cl_disk_class_agg {
    uint8_t disk_class;
    uint32_t disks;
    uint32_t disks_up, disks_down, disks_out, disks_destroyed;
    uint64_t size_bytes;
    int have_usage;
    int has_log_use;
    int has_chunk_use;
    uint64_t young_bytes;
    uint64_t retained_bytes;
    uint64_t retired_bytes;
    uint64_t local_bytes;
    uint64_t index_bytes;
    uint64_t chunk_bytes;
    uint64_t free_bytes;
};

struct cl_disk_summary {
    struct cl_disk_item *items;
    size_t nitems, cap_items;
    char **warnings;
    size_t nwarnings, cap_warnings;
    struct cl_disk_class_agg cls[4]; /* indexed by META_DISK_NVME(1)..META_DISK_HDD(3) */
    uint32_t chunk_fill_mark_pct;
};

static void disk_summary_free(struct cl_disk_summary *ds)
{
    free(ds->items);
    for (size_t i = 0; i < ds->nwarnings; i++)
        free(ds->warnings[i]);
    free(ds->warnings);
    memset(ds, 0, sizeof *ds);
}

static void disk_summary_add_warn(struct cl_disk_summary *ds, const char *msg)
{
    for (size_t i = 0; i < ds->nwarnings; i++)
        if (strcmp(ds->warnings[i], msg) == 0)
            return;
    if (ds->nwarnings == ds->cap_warnings) {
        size_t nc = ds->cap_warnings ? ds->cap_warnings * 2 : 8;
        char **p = realloc(ds->warnings, nc * sizeof *p);
        if (!p)
            return;
        ds->warnings = p;
        ds->cap_warnings = nc;
    }
    char *copy = strdup(msg);
    if (copy)
        ds->warnings[ds->nwarnings++] = copy;
}

static struct cl_disk_item *disk_summary_upsert(struct cl_disk_summary *ds, uint32_t node, const uint8_t sid[16])
{
    for (size_t i = 0; i < ds->nitems; i++)
        if (ds->items[i].node == node && memcmp(ds->items[i].store_id, sid, 16) == 0)
            return &ds->items[i];
    if (ds->nitems == ds->cap_items) {
        size_t nc = ds->cap_items ? ds->cap_items * 2 : 16;
        struct cl_disk_item *p = realloc(ds->items, nc * sizeof *p);
        if (!p)
            return NULL;
        ds->items = p;
        ds->cap_items = nc;
    }
    struct cl_disk_item *it = &ds->items[ds->nitems++];
    memset(it, 0, sizeof *it);
    it->node = node;
    memcpy(it->store_id, sid, 16);
    return it;
}

static uint8_t parse_disk_class_name(const char *s)
{
    if (!strcmp(s, "nvme"))
        return META_DISK_NVME;
    if (!strcmp(s, "ssd"))
        return META_DISK_SSD;
    if (!strcmp(s, "hdd"))
        return META_DISK_HDD;
    return META_DISK_NONE;
}

static uint8_t parse_store_state_name(const char *s)
{
    if (!strcmp(s, "up"))
        return META_STORE_UP;
    if (!strcmp(s, "down"))
        return META_STORE_DOWN;
    if (!strcmp(s, "out"))
        return META_STORE_OUT;
    if (!strcmp(s, "destroyed"))
        return META_STORE_DESTROYED;
    return 0xffu; /* unknown state: never treated as UP */
}

static uint8_t parse_disk_uses_name(const char *s)
{
    if (!strcmp(s, "log,chunk"))
        return META_DISK_USE_ALL;
    if (!strcmp(s, "log"))
        return META_DISK_USE_LOG;
    if (!strcmp(s, "chunk"))
        return META_DISK_USE_CHUNK;
    return 0;
}

/* Parse HBS_DISKS formatted section lines emitted by server/disks.c:disks_sec_format(). */
static void parse_disk_sections(struct cl_disk_summary *ds, const char *sections)
{
    if (!sections || !*sections)
        return;
    const char *p = sections;
    while (*p) {
        const char *nl = strchr(p, '\n');
        size_t l = nl ? (size_t)(nl - p) : strlen(p);
        char line[512];
        if (l >= sizeof line)
            l = sizeof line - 1;
        memcpy(line, p, l);
        line[l] = '\0';
        p = nl ? nl + 1 : p + strlen(p);

        if (strncmp(line, "disks node=", 11) == 0) {
            uint32_t nid = 0, cnt = 0;
            char dhex[40] = "", wkind[32] = "";
            if (sscanf(line, "disks node=%" SCNu32 " warn=allow_shared_device", &nid) == 1) {
                char w[128];
                snprintf(w, sizeof w, "node %" PRIu32 ": allow_shared_device", nid);
                disk_summary_add_warn(ds, w);
            } else if (sscanf(line, "disks node=%" SCNu32 " warn=class_mismatch count=%" SCNu32, &nid, &cnt) == 2) {
                char w[128];
                snprintf(w, sizeof w, "node %" PRIu32 ": class_mismatch (%" PRIu32 ")", nid, cnt);
                disk_summary_add_warn(ds, w);
            } else if (sscanf(line, "disks node=%" SCNu32 " warn=drain_no_space", &nid) == 1) {
                char w[128];
                snprintf(w, sizeof w, "node %" PRIu32 ": drain_no_space", nid);
                disk_summary_add_warn(ds, w);
            } else if (sscanf(line, "disks node=%" SCNu32 " disk=%39s warn=%31s pct=%" SCNu32, &nid, dhex, wkind,
                              &cnt) == 4) {
                char w[160];
                snprintf(w, sizeof w, "node %" PRIu32 " disk %s: %s (%" PRIu32 "%%)", nid, dhex, wkind, cnt);
                disk_summary_add_warn(ds, w);
            }
        } else if (strncmp(line, "disk node=", 10) == 0) {
            uint32_t nid = 0;
            char hex[40] = "", cls[16] = "", uses[24] = "", state[24] = "";
            uint64_t sz = 0, sus = 0, yb = 0, cb = 0, retb = 0, rtdb = 0, locb = 0, ixb = 0;
            int n = sscanf(line,
                           "disk node=%" SCNu32 " id=%39s class=%15s uses=%23s state=%23s size=%" SCNu64
                           " sync_us=%" SCNu64 " young_bytes=%" SCNu64 " chunk_bytes=%" SCNu64
                           " retained_bytes=%" SCNu64 " retired_bytes=%" SCNu64 " local_bytes=%" SCNu64
                           " index_bytes=%" SCNu64,
                           &nid, hex, cls, uses, state, &sz, &sus, &yb, &cb, &retb, &rtdb, &locb, &ixb);
            if (n < 7)
                continue;
            uint8_t sid[16];
            if (parse_hex16(hex, sid) != 0)
                continue;
            uint8_t dc = parse_disk_class_name(cls);
            if (dc < META_DISK_NVME || dc > META_DISK_CLASS_LAST)
                continue;
            uint8_t stv = parse_store_state_name(state);
            struct cl_disk_item *it = disk_summary_upsert(ds, nid, sid);
            if (!it)
                continue;
            /* Metadata is authoritative for registered disks (especially OUT/DESTROYED); heartbeats only supply
             * usage bytes for registered disks and initial fields for not-yet-committed disks. */
            if (!it->from_meta) {
                if (stv == 0xffu) {
                    /* Discard unrecognized unregistered disk row rather than treating it as UP. */
                    if (ds->nitems > 0 && &ds->items[ds->nitems - 1] == it)
                        ds->nitems--;
                    continue;
                }
                it->disk_class = dc;
                uint8_t u = parse_disk_uses_name(uses);
                if (u)
                    it->uses = u;
                it->state = stv;
                if (sz > 0)
                    it->size_bytes = sz;
                it->sync_us = sus;
            } else {
                if (it->size_bytes == 0 && sz > 0)
                    it->size_bytes = sz;
                if (it->sync_us == 0)
                    it->sync_us = sus;
            }
            if (n >= 9) {
                it->have_usage = 1;
                it->young_bytes = yb;
                it->chunk_bytes = cb;
                if (n >= 13) {
                    it->retained_bytes = retb;
                    it->retired_bytes = rtdb;
                    it->local_bytes = locb;
                    it->index_bytes = ixb;
                }
            }
        } else if (strncmp(line, "iostat node=", 12) == 0) {
            uint32_t nid = 0, ar = 0, aw = 0, qr = 0, qw = 0;
            char hex[40] = "";
            uint64_t ro = 0, wo = 0, so = 0, rb = 0, wb = 0, rw = 0, ww = 0, sw = 0;
            int n = sscanf(line,
                           "iostat node=%" SCNu32 " id=%39s r=%" SCNu64 " w=%" SCNu64 " s=%" SCNu64 " rb=%" SCNu64
                           " wb=%" SCNu64 " rw=%" SCNu64 " ww=%" SCNu64 " sw=%" SCNu64 " ar=%" SCNu32 " aw=%" SCNu32
                           " qr=%" SCNu32 " qw=%" SCNu32,
                           &nid, hex, &ro, &wo, &so, &rb, &wb, &rw, &ww, &sw, &ar, &aw, &qr, &qw);
            if (n < 14)
                continue;
            uint8_t sid[16];
            if (parse_hex16(hex, sid) != 0)
                continue;
            struct cl_disk_item *it = disk_summary_upsert(ds, nid, sid);
            if (!it)
                continue;
            it->have_iostat = 1;
            it->read_ops = ro;
            it->write_ops = wo;
            it->sync_ops = so;
            it->read_bytes = rb;
            it->write_bytes = wb;
            it->read_wait_ns = rw;
            it->write_wait_ns = ww;
            it->sync_wait_ns = sw;
            it->active_reads = ar;
            it->active_writes = aw;
            it->queued_reads = qr;
            it->queued_writes = qw;
        }
    }
}

/* Cluster-wide chunk store fill mark in % per §5.6 / E53 (matching server/place.c:chunk_fill_mark_ppm). */
static uint32_t compute_chunk_fill_mark_pct(const struct meta_state *m, int have_meta)
{
    if (!have_meta || m->nmembers == 0)
        return 90;
    int all_racked = 1;
    uint64_t total_cap = 0;
    uint32_t nstorage = 0;
    for (uint32_t i = 0; i < m->nmembers; i++) {
        const struct meta_member *mb = &m->members[i];
        if (mb->state >= META_OUT || mb->role == META_ROLE_COMPUTE || mb->ndisks == 0)
            continue;
        uint64_t mcap = 0;
        for (uint32_t d = 0; d < mb->ndisks && d < META_DISKS_MAX; d++) {
            const struct meta_disk *dk = &mb->disks[d];
            if (dk->state == META_STORE_UP && (dk->uses & META_DISK_USE_CHUNK))
                mcap = status_add_sat(mcap, dk->size_bytes);
        }
        if (mcap == 0)
            continue;
        nstorage++;
        total_cap = status_add_sat(total_cap, mcap);
        if (!mb->rack[0])
            all_racked = 0;
    }
    if (total_cap == 0 || nstorage <= 1)
        return 90;
    uint64_t max_dom = 0;
    for (uint32_t i = 0; i < m->nmembers; i++) {
        const struct meta_member *mb = &m->members[i];
        if (mb->state >= META_OUT || mb->role == META_ROLE_COMPUTE || mb->ndisks == 0)
            continue;
        uint64_t dcap = 0;
        if (all_racked) {
            int seen = 0;
            for (uint32_t j = 0; j < i; j++) {
                if (m->members[j].state < META_OUT && m->members[j].role != META_ROLE_COMPUTE &&
                    m->members[j].ndisks > 0 && !strcmp(m->members[j].rack, mb->rack)) {
                    seen = 1;
                    break;
                }
            }
            if (seen)
                continue;
            for (uint32_t j = i; j < m->nmembers; j++) {
                const struct meta_member *mj = &m->members[j];
                if (mj->state >= META_OUT || mj->role == META_ROLE_COMPUTE || mj->ndisks == 0 ||
                    strcmp(mj->rack, mb->rack) != 0)
                    continue;
                for (uint32_t d = 0; d < mj->ndisks && d < META_DISKS_MAX; d++) {
                    const struct meta_disk *dk = &mj->disks[d];
                    if (dk->state == META_STORE_UP && (dk->uses & META_DISK_USE_CHUNK))
                        dcap = status_add_sat(dcap, dk->size_bytes);
                }
            }
        } else {
            for (uint32_t d = 0; d < mb->ndisks && d < META_DISKS_MAX; d++) {
                const struct meta_disk *dk = &mb->disks[d];
                if (dk->state == META_STORE_UP && (dk->uses & META_DISK_USE_CHUNK))
                    dcap = status_add_sat(dcap, dk->size_bytes);
            }
        }
        if (dcap > max_dom)
            max_dom = dcap;
    }
    if (max_dom >= total_cap)
        return 90;
    uint64_t ppm = (uint64_t)(((__uint128_t)950000u * (total_cap - max_dom)) / total_cap);
    uint32_t pct = (uint32_t)(ppm / 10000u);
    return pct > 95 ? 95 : pct;
}

static void collect_disks(const struct cluster_status *st, const struct meta_state *m, int have_meta,
                          struct cl_disk_summary *ds)
{
    memset(ds, 0, sizeof *ds);
    if (have_meta) {
        for (uint32_t i = 0; i < m->nmembers; i++) {
            const struct meta_member *mb = &m->members[i];
            for (uint32_t j = 0; j < mb->ndisks && j < META_DISKS_MAX; j++) {
                const struct meta_disk *d = &mb->disks[j];
                if (d->disk_class < META_DISK_NVME || d->disk_class > META_DISK_CLASS_LAST)
                    continue;
                struct cl_disk_item *it = disk_summary_upsert(ds, mb->id, d->store_id);
                if (!it)
                    continue;
                it->from_meta = 1;
                it->disk_class = d->disk_class;
                it->uses = d->uses;
                it->state = d->state;
                it->size_bytes = d->size_bytes;
                it->sync_us = d->sync_us;
            }
        }
    }
    for (uint32_t i = 0; i < st->nheard; i++)
        parse_disk_sections(ds, st->heard[i].sections);

    for (int c = META_DISK_NVME; c <= META_DISK_HDD; c++)
        ds->cls[c].disk_class = (uint8_t)c;

    for (size_t i = 0; i < ds->nitems; i++) {
        const struct cl_disk_item *it = &ds->items[i];
        if (it->disk_class < META_DISK_NVME || it->disk_class > META_DISK_HDD)
            continue;
        struct cl_disk_class_agg *a = &ds->cls[it->disk_class];
        a->disks++;
        if (it->state == META_STORE_UP)
            a->disks_up++;
        else if (it->state == META_STORE_DOWN)
            a->disks_down++;
        else if (it->state == META_STORE_OUT)
            a->disks_out++;
        else if (it->state == META_STORE_DESTROYED)
            a->disks_destroyed++;
        if (it->uses & META_DISK_USE_LOG)
            a->has_log_use = 1;
        if (it->uses & META_DISK_USE_CHUNK)
            a->has_chunk_use = 1;
        if (it->state != META_STORE_DESTROYED)
            a->size_bytes = status_add_sat(a->size_bytes, it->size_bytes);
        if (it->have_usage) {
            a->have_usage = 1;
            a->young_bytes = status_add_sat(a->young_bytes, it->young_bytes);
            a->retained_bytes = status_add_sat(a->retained_bytes, it->retained_bytes);
            a->retired_bytes = status_add_sat(a->retired_bytes, it->retired_bytes);
            a->local_bytes = status_add_sat(a->local_bytes, it->local_bytes);
            a->index_bytes = status_add_sat(a->index_bytes, it->index_bytes);
            a->chunk_bytes = status_add_sat(a->chunk_bytes, it->chunk_bytes);
        }
    }
    for (int c = META_DISK_NVME; c <= META_DISK_HDD; c++) {
        struct cl_disk_class_agg *a = &ds->cls[c];
        if (a->have_usage) {
            uint64_t used = status_add_sat(a->young_bytes, a->chunk_bytes);
            a->free_bytes = a->size_bytes > used ? a->size_bytes - used : 0;
        }
    }
    ds->chunk_fill_mark_pct = compute_chunk_fill_mark_pct(m, have_meta);
}

/* Shared cluster health summary used by both text and --json summary printers so they never diverge. */
struct cl_health_summary {
    const char *status;
    uint32_t m_up, m_down, m_drain, m_out, m_dest;
    uint32_t v_ok, v_deg, v_unav, v_lost;
    struct cl_disk_summary ds; /* carries deduplicated warnings[] */
};

static void compute_health_summary(const struct cluster_status *st, const struct meta_state *m, int have_meta,
                                   const struct cl_quorum_info *qi, const struct pout_guard *g,
                                   struct cl_health_summary *out)
{
    memset(out, 0, sizeof *out);
    collect_disks(st, m, have_meta, &out->ds);
    if (have_meta) {
        for (uint32_t i = 0; i < m->nmembers; i++) {
            switch (m->members[i].state) {
            case META_UP: out->m_up++; break;
            case META_DOWN: out->m_down++; break;
            case META_DRAINING: out->m_drain++; break;
            case META_OUT: out->m_out++; break;
            case META_DESTROYED: out->m_dest++; break;
            default: break;
            }
        }
        for (uint32_t i = 0; i < m->nvolumes; i++) {
            const struct meta_volume *v = &m->volumes[i];
            struct cl_vol_view vv;
            compute_vol_view(st, m, v, &vv);
            if (!strcmp(vv.health, "lost"))
                out->v_lost++;
            else if (!strcmp(vv.health, "unavailable"))
                out->v_unav++;
            else if (!strcmp(vv.health, "degraded") || !strcmp(vv.health, "damaged"))
                out->v_deg++;
            else
                out->v_ok++;
            for (uint32_t wi = 0; wi < vv.nwarnings; wi++) {
                char w[192];
                snprintf(w, sizeof w, "%s volume=%" PRIu32 " name=%s", vv.warnings[wi], v->number, v->name);
                disk_summary_add_warn(&out->ds, w);
            }
        }
    }
    if (g && g->active)
        disk_summary_add_warn(&out->ds, "mass_out_guard_active");
    if (have_meta && m->initialised && !qi->has_quorum)
        disk_summary_add_warn(&out->ds, "no_quorum");

    out->status = (!have_meta || !m->initialised)                              ? "uninitialised"
                  : (!qi->has_quorum || out->v_lost > 0 || out->v_unav > 0)    ? "critical"
                  : (out->v_deg > 0 || out->m_down > 0)                        ? "degraded"
                  : (out->ds.nwarnings > 0)                                    ? "warn"
                                                                               : "ok";
}

static void health_summary_free(struct cl_health_summary *hs)
{
    disk_summary_free(&hs->ds);
}

/* ------------------------------------------------------------------ status view printers */

static void status_print_guard(const struct meta_state *m, uint64_t now_ms)
{
    struct pout_guard g;
    pout_guard_eval(m, m->set.out_guard_pct, m->set.out_guard_hold_s, now_ms, &g);
    if (!g.active)
        return;
    uint64_t since_s = now_ms > g.start_ms ? (now_ms - g.start_ms) / UINT64_C(1000) : 0;
    uint64_t left_s = g.due_ms > now_ms ? (g.due_ms - now_ms + UINT64_C(999)) / UINT64_C(1000) : 0;
    const char *why = g.pct_triggered && g.rack_triggered ? "pct+rack" : g.pct_triggered ? "pct" : "rack";
    printf("guard active yes reason %s down %" PRIu32 "/%" PRIu32 " since %" PRIu64 "s bound %" PRIu32 "s left %" PRIu64
           "s\n",
           why, g.ndown, g.non_out, since_s, m->set.out_guard_hold_s, left_s);
}

/* Print a single volume's JSON object (shared between `status volumes --json` and `status volume V --json`). */
static void print_volume_json(const struct cluster_status *st, const struct meta_state *m, const struct meta_volume *v,
                              const char *indent)
{
    struct cl_vol_view vv;
    compute_vol_view(st, m, v, &vv);
    char vu[33];
    hex16(v->uuid, vu);
    char red[32];
    if (v->redundancy == META_RED_EC)
        snprintf(red, sizeof red, "ec=%u+%u", v->ec_k, v->ec_m);
    else
        snprintf(red, sizeof red, "replicas=%" PRIu32, v->nrep);

    printf("%s{\n", indent);
    printf("%s  \"number\": %" PRIu32 ",\n", indent, v->number);
    printf("%s  \"name\": ", indent);
    json_str(stdout, v->name);
    printf(",\n%s  \"uuid\": \"%s\",\n", indent, vu);
    printf("%s  \"kind\": \"%s\",\n", indent, v->kind == META_VOL_SHARED ? "shared" : "replicated");
    printf("%s  \"leader\": %" PRIu32 ",\n", indent, v->leader);
    printf("%s  \"preferred\": %" PRIu32 ",\n", indent, v->nrep ? v->rep[0].node : 0u);
    printf("%s  \"epoch\": %" PRIu64 ",\n", indent, v->epoch);
    printf("%s  \"min_isr\": %" PRIu32 ",\n", indent, v->min_isr);
    printf("%s  \"isr\": [", indent);
    for (uint32_t k = 0; k < v->nisr; k++)
        printf("%s%" PRIu32, k ? ", " : "", v->isr[k]);
    printf("],\n");
    printf("%s  \"isr_version\": %" PRIu64 ",\n", indent, v->isr_version);
    printf("%s  \"set_version\": %" PRIu64 ",\n", indent, v->set_version);
    printf("%s  \"redundancy\": \"%s\",\n", indent, red);
    printf("%s  \"ec_k\": %u,\n", indent, (unsigned)(v->redundancy == META_RED_EC ? v->ec_k : 0));
    printf("%s  \"ec_m\": %u,\n", indent, (unsigned)(v->redundancy == META_RED_EC ? v->ec_m : 0));
    printf("%s  \"gc_suspended\": %s,\n", indent, v->gc_suspended ? "true" : "false");
    printf("%s  \"mixed_class\": %s,\n", indent, vv.mixed_class ? "true" : "false");
    printf("%s  \"rack_survivable\": %s,\n", indent, vv.rack_survivable ? "true" : "false");
    if (vv.young_na)
        printf("%s  \"young_margin\": null,\n", indent);
    else
        printf("%s  \"young_margin\": %d,\n", indent, vv.young_margin);
    if (vv.settled_na)
        printf("%s  \"settled_margin\": null,\n", indent);
    else
        printf("%s  \"settled_margin\": %d,\n", indent, vv.settled_margin);
    printf("%s  \"settled_state\": \"%s\",\n", indent, vv.settled_state);
    printf("%s  \"health\": \"%s\",\n", indent, vv.health);

    printf("%s  \"warnings\": [", indent);
    for (uint32_t k = 0; k < vv.nwarnings; k++) {
        if (k)
            fputs(", ", stdout);
        json_str(stdout, vv.warnings[k]);
    }
    printf("],\n");

    printf("%s  \"replicas\": [", indent);
    for (uint32_t k = 0; k < v->nrep; k++) {
        printf("%s{\"node\": %" PRIu32 ", \"learner\": %s, \"rid\": \"%016" PRIx64 "\", \"open_gen\": %" PRIu64
               ", \"replaces\": %" PRIu32 "}",
               k ? ", " : "", v->rep[k].node, v->rep[k].learner ? "true" : "false", v->rep[k].rid, v->rep[k].open_gen,
               v->rep[k].replaces);
    }
    printf("],\n");

    printf("%s  \"stripe\": [", indent);
    if (v->nstripe > 0) {
        for (uint32_t p = 0; p < v->nstripe && p < META_STRIPE_MAX; p++) {
            printf("%s{\"pos\": %" PRIu32 ", \"node\": %" PRIu32 ", \"state\": \"%s\", \"prev\": %" PRIu32
                   ", \"set_ver\": %" PRIu64 "}",
                   p ? ", " : "", p, v->stripe[p], meta_stripe_state_name(v->stripe_pos[p].state),
                   v->stripe_pos[p].prev, v->stripe_pos[p].set_ver);
        }
    }
    printf("],\n");

    printf("%s  \"reports\": [", indent);
    int nrep_out = 0;
    for (uint32_t i = 0; i < st->nheard; i++) {
        const struct cluster_heard *h = &st->heard[i];
        for (uint32_t j = 0; j < h->nvols; j++) {
            const struct cluster_vol_status *vs = &h->vols[j];
            if (vs->v.volume != v->number)
                continue;
            printf("%s{\"node\": %" PRIu32 ", \"role\": \"%s\", \"health\": \"%s\", \"fault_reason\": \"%s\", "
                   "\"epoch\": %" PRIu64 ", \"domain\": ",
                   nrep_out++ ? ", " : "", h->id, vol_report_role_name(vs->v.role),
                   vol_report_health_name(vs->v.health), cluster_fault_reason_name(vs->v.fault_reason), vs->v.epoch);
            json_str_or_null(stdout, vs->v.domain);
            printf(", \"local_fault_s\": %" PRIu64 ", \"fenced_age_ms\": %" PRIu64 "}", vs->local_fault_s,
                   vs->v.fenced_age_ms);
        }
    }
    printf("],\n");

    printf("%s  \"rebuild\": {\"active\": %s, \"stalled\": %s, \"bytes_done\": %" PRIu64 ", \"bytes_total\": %" PRIu64
           ", \"entries\": [",
           indent, vv.rebuild_active ? "true" : "false", vv.rebuild_stalled ? "true" : "false", vv.rebuild_bytes_done,
           vv.rebuild_bytes_total);
    int ne = 0;
    for (uint32_t i = 0; i < st->nheard; i++) {
        const struct cluster_heard *h = &st->heard[i];
        for (uint32_t j = 0; j < h->nprogress_vols; j++) {
            const struct creport_vol_progress *vp = &h->progress_vols[j];
            if (vp->volume != v->number || vp->role == CREPORT_REBUILD_NONE)
                continue;
            printf("%s{\"node\": %" PRIu32 ", \"role\": \"%s\", \"bytes_done\": %" PRIu64 ", \"bytes_total\": %" PRIu64
                   ", \"started_ms\": %" PRIu64 ", \"last_progress_ms\": %" PRIu64 ", \"stalled\": %s}",
                   ne++ ? ", " : "", h->id, creport_rebuild_role_name(vp->role), vp->bytes_done, vp->bytes_total,
                   vp->started_ms, vp->last_progress_ms, vp->stalled ? "true" : "false");
        }
    }
    printf("], \"fills\": [");
    int nf = 0;
    if (v->redundancy == META_RED_EC) {
        for (uint32_t p = 0; p < v->nstripe && p < META_STRIPE_MAX; p++) {
            if (v->stripe_pos[p].state != META_STRIPE_FILLING)
                continue;
            const struct cluster_fill_report *fr = NULL;
            for (uint32_t i = 0; i < st->nheard && !fr; i++) {
                if (st->heard[i].id != v->stripe[p])
                    continue;
                for (uint32_t fi = 0; fi < st->heard[i].nfills; fi++) {
                    const struct cluster_fill_report *c = &st->heard[i].fills[fi];
                    if (c->volume == v->number && c->pos == p && c->version == v->stripe_version) {
                        fr = c;
                        break;
                    }
                }
            }
            printf("%s{\"pos\": %" PRIu32 ", \"node\": %" PRIu32 ", \"prev\": %" PRIu32 ", \"version\": %" PRIu64
                   ", \"done\": %" PRIu64 ", \"total\": %" PRIu64 ", \"whole\": %s}",
                   nf++ ? ", " : "", p, v->stripe[p], v->stripe_pos[p].prev, v->stripe_version, fr ? fr->done : 0,
                   fr ? fr->total : 0, (fr && fr->whole) ? "true" : "false");
        }
    }
    printf("]},\n");

    printf("%s  \"settle_backlog\": {\"keys_waiting\": %" PRIu32 ", \"oldest_wait_s\": %" PRIu64 "},\n", indent,
           vv.settle_keys_waiting, vv.settle_oldest_wait_s);
    printf("%s  \"young_scrub_age_s\": %" PRIu64 ",\n", indent, vv.young_scrub_age_s);
    if (v->conv.phase != META_CONV_NONE) {
        char ctgt[32], corig[32];
        if (v->conv.target_redundancy == META_RED_EC)
            snprintf(ctgt, sizeof ctgt, "ec=%u+%u", v->conv.target_k, v->conv.target_m);
        else
            snprintf(ctgt, sizeof ctgt, "replicas=%" PRIu32, v->conv.target_replicas);
        if (v->conv.orig_redundancy == META_RED_EC)
            snprintf(corig, sizeof corig, "ec=%u+%u", v->conv.orig_k, v->conv.orig_m);
        else
            snprintf(corig, sizeof corig, "replicas=%" PRIu32, v->conv.orig_replicas);
        printf("%s  \"conversion\": {\"phase\": \"%s\", \"target\": \"%s\", \"orig\": \"%s\", \"target_replicas\": %" PRIu32
               ", \"new_stripe_version\": %" PRIu64 ", \"old_objects_remaining\": ",
               indent, meta_conv_phase_name(v->conv.phase), ctgt, corig, v->conv.target_replicas,
               v->conv.new_stripe_version);
        if (vv.conv_old_known)
            printf("%" PRIu64 "}\n", vv.conv_old_objs);
        else
            fputs("null}\n", stdout);
    } else {
        printf("%s  \"conversion\": null\n", indent);
    }
    printf("%s}", indent);
}

/* View 1: `tsdb cluster status [--json] PEER` */
static void print_status_summary_text(const struct cluster_status *st)
{
    static const char *const mode[] = {"none", "core", "watch"};
    printf("node %" PRIu32 " mode %s role %s term %" PRIu64 " leader %" PRIu32 " commit %" PRIu64
           " applied %" PRIu64 "\n",
           st->self, st->mode < 3 ? mode[st->mode] : "?", st->mode == CLUSTER_MODE_CORE ? role_name(st->role) : "-",
           st->term, st->leader, st->commit, st->applied);
    if (st->stale)
        printf("stale this is the copy of an earlier run; no watch stream has confirmed it yet\n");
    struct meta_state m;
    meta_init(&m);
    if (!st->image_len || meta_snapshot_decode(&m, st->image, st->image_len) != META_OK) {
        printf("cluster %s\n", st->image_len ? "(the state does not decode)" : "(no state yet)");
        meta_free(&m);
        return;
    }
    uint64_t now_ms = status_now_ms(st);
    char u[33];
    hex16(m.uuid, u);
    if (m.initialised)
        printf("cluster %s replication %" PRIu32 " min_isr %" PRIu32 " node_timeout_ms %" PRIu32
               " heartbeat_ms %" PRIu32 " voter_replace_s %" PRIu32 " voters_max %" PRIu32 " mode %s failover %s"
               " read_barrier %s lease_s %" PRIu32 " restore_gen %" PRIu64 "\n",
               u, m.set.replication, m.set.min_isr, m.set.node_timeout_ms, m.set.heartbeat_ms, m.set.voter_replace_s,
               m.set.voters, m.mode == META_MODE_SHARED ? "shared" : "replicated",
               m.set.failover == META_FAILOVER_BMC        ? "bmc"
               : m.set.failover == META_FAILOVER_ATTESTED ? "attested"
                                                          : "lease",
               m.set.read_barrier ? "on" : "off", m.set.lease_s, m.restore_gen);
    if (m.initialised) {
        uint8_t rfu[16];
        uint64_t rfid = 0;
        if (meta_restored_from(&m, rfu, &rfid)) {
            char rfu_hex[33];
            hex16(rfu, rfu_hex);
            printf("restored_from %s backup %" PRIu64 "%s\n", rfu_hex, rfid, m.restore_active ? " (restoring)" : "");
        }
        printf("replicated lease_ms %" PRIu32 " drift_ppm %" PRIu32 " unanswered_ms %" PRIu32
               " commit_interval_ms %" PRIu32 " repl_retain_mb %" PRIu32 " repl_retain_s %" PRIu32
               " idle_seal_ms %" PRIu32 " rebuild_mb_s %" PRIu32 " rebuild_max %" PRIu32 " transfer_wait_ms %" PRIu32
               " leader_balance_s %" PRIu32 "\n",
               m.set.lease_ms, m.set.drift_ppm, m.set.unanswered_ms, m.set.commit_interval_ms, m.set.repl_retain_mb,
               m.set.repl_retain_s, m.set.idle_seal_ms, m.set.rebuild_mb_s, m.set.rebuild_max, m.set.transfer_wait_ms,
               m.set.leader_balance_s);
        printf("failure rebuild_after_s %" PRIu32 " opening_hold_s %" PRIu32 " failstop_out_s %" PRIu32
               " out_guard_pct %" PRIu32 " out_guard_hold_s %" PRIu32 " repl_retain_down_gb %" PRIu32
               " young_high_pct %" PRIu32 " balance_mb_s %" PRIu32 " rebuild_concurrency %" PRIu32 "\n",
               m.set.rebuild_after_s, m.set.opening_hold_s, m.set.failstop_out_s, m.set.out_guard_pct,
               m.set.out_guard_hold_s, m.set.repl_retain_down_gb, m.set.young_high_pct, m.set.balance_mb_s,
               m.set.rebuild_concurrency);
        printf("scrub scrub_days %" PRIu32 " scrub_mb_s %" PRIu32 " scrub_out_count %" PRIu32
               " log_on_hdd %s young_warn_pct %" PRIu32 " young_move_pct %" PRIu32 " disk_stall_s %" PRIu32 "\n",
               m.set.scrub_days, m.set.scrub_mb_s, m.set.scrub_out_count, m.set.log_on_hdd ? "on" : "off",
               m.set.young_warn_pct, m.set.young_move_pct, m.set.disk_stall_s);
    } else {
        printf("cluster %s (not initialised)\n", u);
    }

    struct cl_quorum_info qi;
    compute_quorum(st, &m, 1, &qi);
    printf("group voters");
    for (uint32_t i = 0; i < qi.nvoters; i++)
        printf("%s%" PRIu32, i ? "," : " ", qi.voters[i]);
    printf("%s learners", qi.nvoters ? "" : " -");
    for (uint32_t i = 0; i < qi.nlearners; i++)
        printf("%s%" PRIu32, i ? "," : " ", qi.learners[i]);
    printf("%s\n", qi.nlearners ? "" : " -");
    struct pout_guard g = {0};
    if (m.initialised) {
        printf("quorum %s voters_up %" PRIu32 "/%" PRIu32 " needed %" PRIu32 "\n", qi.has_quorum ? "yes" : "no",
               qi.voters_up, qi.nvoters, qi.quorum_needed);
        pout_guard_eval(&m, m.set.out_guard_pct, m.set.out_guard_hold_s, now_ms, &g);
        status_print_guard(&m, now_ms);
    }

    for (uint32_t i = 0; i < m.nmembers; i++) {
        const struct meta_member *mb = &m.members[i];
        char heard[48] = "never";
        const struct cluster_heard *h = find_heard(st, mb->id);
        if (h && h->ago_ms != UINT64_MAX)
            snprintf(heard, sizeof heard, "%" PRIu64 "ms", h->ago_ms);
        printf("member %" PRIu32 " %s incarnation %" PRIu64 " addr %s peer %s rack %s heard %s feed %s voter_ok %d"
               " volumes_ok %d core_dropped %d read_barrier %s",
               mb->id, meta_member_state_name(mb->state), mb->incarnation, mb->addr, mb->peer,
               mb->rack[0] ? mb->rack : "-", heard, mb->power_feed[0] ? mb->power_feed : "-",
               !!(mb->flags & META_MF_VOTER_OK), !!(mb->flags & META_MF_VOLUMES_OK), h ? h->core_dropped : 0,
               !h || (!h->flags && !h->state_free) ? "?" : h->read_barrier ? "on" : "off");
        if (mb->state == META_DOWN && mb->down_since_ms) {
            uint64_t age_s = now_ms > mb->down_since_ms ? (now_ms - mb->down_since_ms) / 1000ull : 0;
            uint32_t base_s = mb->down_reason == META_DOWN_FAILSTOP ? m.set.failstop_out_s : m.set.rebuild_after_s;
            uint64_t due_ms = status_add_sat(mb->down_since_ms, (uint64_t)base_s * 1000ull);
            if (h && h->opening && h->ago_ms != UINT64_MAX &&
                (m.set.node_timeout_ms == 0 || h->ago_ms < m.set.node_timeout_ms))
                due_ms = status_add_sat(due_ms, (uint64_t)m.set.opening_hold_s * 1000ull);
            if (mb->hold_until_ms > due_ms)
                due_ms = mb->hold_until_ms;
            uint64_t out_in_s = due_ms > now_ms ? (due_ms - now_ms + 999ull) / 1000ull : 0;
            printf(" down_reason %s down_age %" PRIu64 "s out_in %" PRIu64 "s",
                   meta_down_reason_name(mb->down_reason), age_s, out_in_s);
        }
        if (mb->hold_until_ms > now_ms)
            printf(" hold_left %" PRIu64 "s", (mb->hold_until_ms - now_ms + UINT64_C(999)) / UINT64_C(1000));
        if (mb->replaced_by)
            printf(" replaced_by %" PRIu32, mb->replaced_by);
        if (mb->role != META_ROLE_BOTH || mb->ndisks > 0)
            printf(" role %s cap %s disks %" PRIu32, meta_role_name(mb->role), meta_cap_name(mb->capability),
                   mb->ndisks);
        printf("\n");
        for (uint32_t j = 0; j < mb->ndisks && j < META_DISKS_MAX; j++) {
            const struct meta_disk *d = &mb->disks[j];
            char sid[33];
            hex16(d->store_id, sid);
            const char *uses = (d->uses == META_DISK_USE_ALL)     ? "log,chunk"
                               : (d->uses == META_DISK_USE_LOG)   ? "log"
                               : (d->uses == META_DISK_USE_CHUNK) ? "chunk"
                                                                  : "-";
            printf("disk node %" PRIu32 " store %s class %s uses %s size %" PRIu64 " sync_us %" PRIu64 " state %s\n",
                   mb->id, sid, meta_disk_class_name(d->disk_class), uses, d->size_bytes, d->sync_us,
                   meta_store_state_name(d->state));
        }
        for (uint32_t j = 0; h && j < h->nvols; j++) {
            const struct cluster_vol_status *v = &h->vols[j];
            printf("volume-report node %" PRIu32 " volume %" PRIu32 " role %s health %s epoch %" PRIu64
                   " domain %s local_fault_s %" PRIu64 " fenced_age_ms %" PRIu64 "\n",
                   mb->id, v->v.volume, vol_report_role_name(v->v.role), vol_report_health_name(v->v.health),
                   v->v.epoch, v->v.domain[0] ? v->v.domain : "-", v->local_fault_s, v->v.fenced_age_ms);
        }
        for (uint32_t j = 0; h && j < h->ndoms; j++)
            printf("domain-report node %" PRIu32 " %s %s\n", mb->id, h->doms[j].name,
                   h->doms[j].state == CL_DOM_OK ? "ok" : h->doms[j].state == CL_DOM_SLOW ? "slow" : "fault");
        for (uint32_t j = 0; h && j < h->nprogress_vols; j++) {
            const struct creport_vol_progress *vp = &h->progress_vols[j];
            if (vp->role == CREPORT_REBUILD_NONE && vp->settle_keys_waiting == 0 && vp->young_scrub_age_s == 0)
                continue;
            printf("progress node %" PRIu32 " volume %" PRIu32 " role %s done %" PRIu64 "/%" PRIu64
                   " started_ms %" PRIu64 " last_progress_ms %" PRIu64 " stalled %u settle_keys %" PRIu32
                   " settle_oldest_s %" PRIu64 " young_scrub_age_s %" PRIu64 "\n",
                   mb->id, vp->volume, creport_rebuild_role_name(vp->role), vp->bytes_done, vp->bytes_total,
                   vp->started_ms, vp->last_progress_ms, (unsigned)vp->stalled, vp->settle_keys_waiting,
                   vp->settle_oldest_wait_s, vp->young_scrub_age_s);
        }
        for (uint32_t j = 0; h && j < h->nprogress_stores; j++) {
            const struct creport_store_progress *sp = &h->progress_stores[j];
            if (sp->scrub_age_s == 0 && sp->drain_bytes_left == 0)
                continue;
            printf("store-progress node %" PRIu32 " store %" PRIu32 " scrub_age_s %" PRIu64
                   " drain_bytes_left %" PRIu64 "\n",
                   mb->id, sp->store, sp->scrub_age_s, sp->drain_bytes_left);
        }
    }

    for (uint32_t i = 0; i < m.nvolumes; i++) {
        const struct meta_volume *v = &m.volumes[i];
        struct cl_vol_view vv;
        compute_vol_view(st, &m, v, &vv);

        char vu[33];
        hex16(v->uuid, vu);
        printf("volume %" PRIu32 " name %s uuid %s leader %" PRIu32 " epoch %" PRIu64 " min_isr %" PRIu32 " replicas",
               v->number, v->name, vu, v->leader, v->epoch, v->min_isr);
        for (uint32_t k = 0; k < v->nrep; k++)
            printf("%s%" PRIu32 "%s", k ? "," : " ", v->rep[k].node, v->rep[k].learner ? "(learner)" : "");
        printf(" isr");
        for (uint32_t k = 0; k < v->nisr; k++)
            printf("%s%" PRIu32, k ? "," : " ", v->isr[k]);
        printf("%s isr_version %" PRIu64 " set_version %" PRIu64, v->nisr ? "" : " -", v->isr_version, v->set_version);
        if (v->nrep) /* leader balance (D15) moves the leadership back to rep[0] */
            printf(" preferred %" PRIu32, v->rep[0].node);
        if (v->redundancy == META_RED_EC) { /* R8: the stripe group by position (E9) and the orphan collection (E14) */
            printf(" redundancy ec=%u+%u stripe", v->ec_k, v->ec_m);
            for (uint32_t k = 0; k < v->nstripe && k < META_STRIPE_MAX; k++)
                printf("%s%" PRIu32, k ? "," : " ", v->stripe[k]);
            printf(" stripe_version %" PRIu64 " gc_suspended %u", v->stripe_version, v->gc_suspended);
            if (vv.mixed_class)
                printf(" mixed_class 1");
        } else {
            printf(" redundancy replicas=%" PRIu32, v->nrep);
            if (v->nstripe > 0) {
                printf(" stripe");
                for (uint32_t k = 0; k < v->nstripe && k < META_STRIPE_MAX; k++)
                    printf("%s%" PRIu32, k ? "," : " ", v->stripe[k]);
                printf(" stripe_version %" PRIu64, v->stripe_version);
            }
        }
        printf(" rack loss survivable: %s\n", vv.rack_survivable ? "yes" : "no");
        if (v->conv.phase != META_CONV_NONE) {
            char ctgt[32], corig[32];
            if (v->conv.target_redundancy == META_RED_EC)
                snprintf(ctgt, sizeof ctgt, "ec=%u+%u", v->conv.target_k, v->conv.target_m);
            else
                snprintf(ctgt, sizeof ctgt, "replicas=%" PRIu32, v->conv.target_replicas);
            if (v->conv.orig_redundancy == META_RED_EC)
                snprintf(corig, sizeof corig, "ec=%u+%u", v->conv.orig_k, v->conv.orig_m);
            else
                snprintf(corig, sizeof corig, "replicas=%" PRIu32, v->conv.orig_replicas);
            printf("conversion volume %" PRIu32 " phase %s target %s orig %s target_replicas %" PRIu32
                   " new_stripe_version %" PRIu64 " old_objects ",
                   v->number, meta_conv_phase_name(v->conv.phase), ctgt, corig, v->conv.target_replicas,
                   v->conv.new_stripe_version);
            if (vv.conv_old_known)
                printf("%" PRIu64 "\n", vv.conv_old_objs);
            else
                puts("-");
        }
        if (v->redundancy == META_RED_EC && vv.mixed_class)
            printf("health warn=mixed_stripe_class volume=%" PRIu32 " name=%s\n", v->number, v->name);
        for (uint32_t k = 0; k < v->nrep; k++) {
            printf("replica volume %" PRIu32 " node %" PRIu32 " rid %016" PRIx64 " open_gen %" PRIu64, v->number,
                   v->rep[k].node, v->rep[k].rid, v->rep[k].open_gen);
            if (v->rep[k].replaces) /* a move in progress: this learner takes that member's slot (D10) */
                printf(" replaces %" PRIu32, v->rep[k].replaces);
            printf("\n");
        }
        if (v->redundancy == META_RED_EC) {
            for (uint32_t p = 0; p < v->nstripe && p < META_STRIPE_MAX; p++) {
                if (v->stripe_pos[p].state != META_STRIPE_FILLING)
                    continue;
                const struct cluster_fill_report *fr = NULL;
                for (uint32_t j = 0; j < st->nheard && !fr; j++) {
                    if (st->heard[j].id != v->stripe[p])
                        continue;
                    for (uint32_t fi = 0; fi < st->heard[j].nfills; fi++) {
                        const struct cluster_fill_report *c = &st->heard[j].fills[fi];
                        if (c->volume == v->number && c->pos == p && c->version == v->stripe_version) {
                            fr = c;
                            break;
                        }
                    }
                }
                printf("fill volume %" PRIu32 " pos %" PRIu32 " node %" PRIu32 " prev %" PRIu32 " version %" PRIu64
                       " done %" PRIu64 "/%" PRIu64 " whole %u\n",
                       v->number, p, v->stripe[p], v->stripe_pos[p].prev, v->stripe_version, fr ? fr->done : 0,
                       fr ? fr->total : 0, fr ? fr->whole : 0u);
            }
        }
    }
    if (m.initialised) {
        struct cl_health_summary hs;
        compute_health_summary(st, &m, 1, &qi, &g, &hs);
        printf("health summary %s volumes_ok %" PRIu32 "/%" PRIu32 " degraded %" PRIu32 " unavailable %" PRIu32
               " lost %" PRIu32 " warnings %zu\n",
               hs.status, hs.v_ok, m.nvolumes, hs.v_deg, hs.v_unav, hs.v_lost, hs.ds.nwarnings);
        health_summary_free(&hs);
    }
    printf("volumes %" PRIu32 " users %" PRIu32 "\n", m.nvolumes, m.nusers);
    if (st->ntr >= CL_TR_N) /* the Raft leader's side counts on the member that ran them, the rest on every member */
        printf("transfers started %" PRIu64 " done %" PRIu64 " timed_out %" PRIu64 " cancelled %" PRIu64
               " fell_back %" PRIu64 " balance %" PRIu64 " drains_timed_out %" PRIu64 " resumed_blind %" PRIu64
               " ready %" PRIu64 " cuts %" PRIu64 "\n",
               st->tr[CL_TR_STARTED], st->tr[CL_TR_DONE], st->tr[CL_TR_TIMEDOUT], st->tr[CL_TR_CANCELLED],
               st->tr[CL_TR_FALLBACK], st->tr[CL_TR_BALANCE], st->tr[CL_TR_DRAIN_TIMEDOUT], st->tr[CL_TR_BLIND],
               st->tr[CL_TR_READY], st->tr[CL_TR_CUTS]);
    if (st->ntr >= CL_TR_N) /* replica moves (cmove.c): counted on the Raft leader that ran them */
        printf("moves started %" PRIu64 " done %" PRIu64 " cancelled %" PRIu64 "\n", st->tr[CL_TR_MV_STARTED],
               st->tr[CL_TR_MV_DONE], st->tr[CL_TR_MV_CANCELLED]);
    fputs(st->moves, stdout); /* "move volume V node A -> node B: STEP, AGE s", one per move running */
    fputs(st->links, stdout); /* "peer links KIND: none N header N full N tcp N rdma N", the answering server's */
    meta_free(&m);
}

static void print_status_summary_json(const struct cluster_status *st)
{
    static const char *const mode[] = {"none", "core", "watch"};
    struct meta_state m;
    meta_init(&m);
    int have_meta = st->image_len && meta_snapshot_decode(&m, st->image, st->image_len) == META_OK;
    uint64_t now_ms = status_now_ms(st);

    struct cl_quorum_info qi;
    compute_quorum(st, &m, have_meta, &qi);

    struct pout_guard g = {0};
    if (have_meta && m.initialised)
        pout_guard_eval(&m, m.set.out_guard_pct, m.set.out_guard_hold_s, now_ms, &g);

    struct cl_health_summary hs;
    compute_health_summary(st, &m, have_meta, &qi, &g, &hs);

    fputs("{\n", stdout);
    fputs("  \"view\": \"summary\",\n", stdout);
    printf("  \"node\": {\"id\": %" PRIu32 ", \"mode\": \"%s\", \"role\": ", st->self,
           st->mode < 3 ? mode[st->mode] : "?");
    if (st->mode == CLUSTER_MODE_CORE)
        json_str(stdout, role_name(st->role));
    else
        fputs("null", stdout);
    printf(", \"stale\": %s, \"term\": %" PRIu64 ", \"leader\": %" PRIu32 ", \"commit\": %" PRIu64
           ", \"applied\": %" PRIu64 ", \"users_caught_up\": %s},\n",
           st->stale ? "true" : "false", st->term, st->leader, st->commit, st->applied,
           st->users_caught_up ? "true" : "false");

    if (have_meta) {
        char u[33];
        hex16(m.uuid, u);
        printf("  \"cluster\": {\"uuid\": \"%s\", \"initialised\": %s, \"mode\": \"%s\", \"restore_gen\": %" PRIu64
               ", \"settings_version\": %" PRIu64,
               u, m.initialised ? "true" : "false", m.mode == META_MODE_SHARED ? "shared" : "replicated",
               m.restore_gen, m.settings_version);
        uint8_t rfu[16];
        uint64_t rfid = 0;
        if (meta_restored_from(&m, rfu, &rfid)) {
            char rfu_hex[33];
            hex16(rfu, rfu_hex);
            printf(", \"restored_from\": {\"cluster_uuid\": \"%s\", \"backup_id\": %" PRIu64 ", \"active\": %s}",
                   rfu_hex, rfid, m.restore_active ? "true" : "false");
        }
        fputs("},\n", stdout);
    } else {
        fputs("  \"cluster\": null,\n", stdout);
    }

    printf("  \"quorum\": {\"has_quorum\": %s, \"raft_leader\": %" PRIu32 ", \"term\": %" PRIu64 ", \"voters\": [",
           qi.has_quorum ? "true" : "false", qi.raft_leader, qi.term);
    for (uint32_t i = 0; i < qi.nvoters; i++)
        printf("%s%" PRIu32, i ? ", " : "", qi.voters[i]);
    fputs("], \"learners\": [", stdout);
    for (uint32_t i = 0; i < qi.nlearners; i++)
        printf("%s%" PRIu32, i ? ", " : "", qi.learners[i]);
    printf("], \"voters_total\": %" PRIu32 ", \"voters_up\": %" PRIu32 ", \"quorum_needed\": %" PRIu32 "},\n",
           qi.nvoters, qi.voters_up, qi.quorum_needed);

    if (have_meta && m.initialised) {
        const char *fo = m.set.failover == META_FAILOVER_BMC        ? "bmc"
                         : m.set.failover == META_FAILOVER_ATTESTED ? "attested"
                                                                    : "lease";
        printf("  \"settings\": {\n"
               "    \"replication\": %" PRIu32 ", \"min_isr\": %" PRIu32 ", \"node_timeout_ms\": %" PRIu32 ",\n"
               "    \"heartbeat_ms\": %" PRIu32 ", \"isr_lag_ms\": %" PRIu32 ", \"rebuild_after_s\": %" PRIu32 ",\n"
               "    \"voter_replace_s\": %" PRIu32 ", \"voters_max\": %" PRIu32 ", \"volumes_per_server\": %" PRIu32
               ",\n"
               "    \"failover\": \"%s\", \"read_barrier\": %s, \"lease_s\": %" PRIu32 ",\n"
               "    \"lease_ms\": %" PRIu32 ", \"drift_ppm\": %" PRIu32 ", \"unanswered_ms\": %" PRIu32 ",\n"
               "    \"commit_interval_ms\": %" PRIu32 ", \"repl_retain_mb\": %" PRIu32 ", \"repl_retain_s\": %" PRIu32
               ",\n"
               "    \"idle_seal_ms\": %" PRIu32 ", \"rebuild_mb_s\": %" PRIu32 ", \"rebuild_max\": %" PRIu32 ",\n"
               "    \"transfer_wait_ms\": %" PRIu32 ", \"leader_balance_s\": %" PRIu32 ", \"opening_hold_s\": %" PRIu32
               ",\n"
               "    \"failstop_out_s\": %" PRIu32 ", \"out_guard_pct\": %" PRIu32 ", \"out_guard_hold_s\": %" PRIu32
               ",\n"
               "    \"repl_retain_down_gb\": %" PRIu32 ", \"young_high_pct\": %" PRIu32 ", \"balance_mb_s\": %" PRIu32
               ",\n"
               "    \"rebuild_concurrency\": %" PRIu32 ", \"scrub_days\": %" PRIu32 ", \"scrub_mb_s\": %" PRIu32 ",\n"
               "    \"scrub_out_count\": %" PRIu32 ", \"log_on_hdd\": %s, \"young_warn_pct\": %" PRIu32 ",\n"
               "    \"young_move_pct\": %" PRIu32 ", \"disk_stall_s\": %" PRIu32 ", \"balance\": %s\n"
               "  },\n",
               m.set.replication, m.set.min_isr, m.set.node_timeout_ms, m.set.heartbeat_ms, m.set.isr_lag_ms,
               m.set.rebuild_after_s, m.set.voter_replace_s, m.set.voters, m.set.volumes_per_server, fo,
               m.set.read_barrier ? "true" : "false", m.set.lease_s, m.set.lease_ms, m.set.drift_ppm,
               m.set.unanswered_ms, m.set.commit_interval_ms, m.set.repl_retain_mb, m.set.repl_retain_s,
               m.set.idle_seal_ms, m.set.rebuild_mb_s, m.set.rebuild_max, m.set.transfer_wait_ms,
               m.set.leader_balance_s, m.set.opening_hold_s, m.set.failstop_out_s, m.set.out_guard_pct,
               m.set.out_guard_hold_s, m.set.repl_retain_down_gb, m.set.young_high_pct, m.set.balance_mb_s,
               m.set.rebuild_concurrency, m.set.scrub_days, m.set.scrub_mb_s, m.set.scrub_out_count,
               m.set.log_on_hdd ? "true" : "false", m.set.young_warn_pct, m.set.young_move_pct, m.set.disk_stall_s,
               m.set.balance ? "true" : "false");
    } else {
        fputs("  \"settings\": null,\n", stdout);
    }

    uint64_t g_since = (g.active && now_ms > g.start_ms) ? (now_ms - g.start_ms) / 1000ull : 0;
    uint64_t g_left = (g.active && g.due_ms > now_ms) ? (g.due_ms - now_ms + 999ull) / 1000ull : 0;
    const char *g_why = !g.active                              ? "none"
                        : (g.pct_triggered && g.rack_triggered) ? "pct+rack"
                        : g.pct_triggered                      ? "pct"
                                                               : "rack";
    printf("  \"guard\": {\"active\": %s, \"reason\": \"%s\", \"down\": %" PRIu32 ", \"non_out\": %" PRIu32
           ", \"since_s\": %" PRIu64 ", \"bound_s\": %" PRIu32 ", \"left_s\": %" PRIu64 "},\n",
           g.active ? "true" : "false", g_why, g.ndown, g.non_out, g_since,
           (have_meta && m.initialised) ? m.set.out_guard_hold_s : 0u, g_left);

    printf("  \"health\": {\"status\": \"%s\", \"members_total\": %" PRIu32 ", \"members_up\": %" PRIu32
           ", \"members_down\": %" PRIu32 ", \"members_draining\": %" PRIu32 ", \"members_out\": %" PRIu32
           ", \"members_destroyed\": %" PRIu32 ", \"volumes_total\": %" PRIu32 ", \"volumes_ok\": %" PRIu32
           ", \"volumes_degraded\": %" PRIu32 ", \"volumes_unavailable\": %" PRIu32 ", \"volumes_lost\": %" PRIu32
           ", \"warnings\": [",
           hs.status, have_meta ? m.nmembers : 0u, hs.m_up, hs.m_down, hs.m_drain, hs.m_out, hs.m_dest,
           have_meta ? m.nvolumes : 0u, hs.v_ok, hs.v_deg, hs.v_unav, hs.v_lost);
    for (size_t i = 0; i < hs.ds.nwarnings; i++) {
        if (i)
            fputs(", ", stdout);
        json_str(stdout, hs.ds.warnings[i]);
    }
    fputs("]},\n", stdout);

    fputs("  \"members\": [", stdout);
    if (have_meta && m.nmembers > 0) {
        fputc('\n', stdout);
        for (uint32_t i = 0; i < m.nmembers; i++) {
            const struct meta_member *mb = &m.members[i];
            const struct cluster_heard *h = find_heard(st, mb->id);
            printf("    {\"id\": %" PRIu32 ", \"state\": \"%s\", \"incarnation\": %" PRIu64 ", \"addr\": ", mb->id,
                   meta_member_state_name(mb->state), mb->incarnation);
            json_str(stdout, mb->addr);
            fputs(", \"peer\": ", stdout);
            json_str(stdout, mb->peer);
            fputs(", \"rack\": ", stdout);
            json_str_or_null(stdout, mb->rack);
            fputs(", \"power_feed\": ", stdout);
            json_str_or_null(stdout, mb->power_feed);
            fputs(", \"heard_ms\": ", stdout);
            if (h && h->ago_ms != UINT64_MAX)
                printf("%" PRIu64, h->ago_ms);
            else
                fputs("null", stdout);
            printf(", \"voter_ok\": %s, \"volumes_ok\": %s, \"core_dropped\": %s, \"read_barrier\": ",
                   (mb->flags & META_MF_VOTER_OK) ? "true" : "false",
                   (mb->flags & META_MF_VOLUMES_OK) ? "true" : "false", (h && h->core_dropped) ? "true" : "false");
            if (!h || (!h->flags && !h->state_free))
                fputs("null", stdout);
            else
                fputs(h->read_barrier ? "true" : "false", stdout);
            printf(", \"role\": \"%s\", \"capability\": \"%s\", \"disks\": %" PRIu32, meta_role_name(mb->role),
                   meta_cap_name(mb->capability), mb->ndisks);
            if (mb->state == META_DOWN && mb->down_since_ms) {
                uint64_t age_s = now_ms > mb->down_since_ms ? (now_ms - mb->down_since_ms) / 1000ull : 0;
                uint32_t base_s =
                    mb->down_reason == META_DOWN_FAILSTOP ? m.set.failstop_out_s : m.set.rebuild_after_s;
                uint64_t due_ms = status_add_sat(mb->down_since_ms, (uint64_t)base_s * 1000ull);
                if (h && h->opening && h->ago_ms != UINT64_MAX &&
                    (m.set.node_timeout_ms == 0 || h->ago_ms < m.set.node_timeout_ms))
                    due_ms = status_add_sat(due_ms, (uint64_t)m.set.opening_hold_s * 1000ull);
                if (mb->hold_until_ms > due_ms)
                    due_ms = mb->hold_until_ms;
                uint64_t out_in_s = due_ms > now_ms ? (due_ms - now_ms + 999ull) / 1000ull : 0;
                printf(", \"down_reason\": \"%s\", \"down_age_s\": %" PRIu64 ", \"out_in_s\": %" PRIu64,
                       meta_down_reason_name(mb->down_reason), age_s, out_in_s);
            } else {
                fputs(", \"down_reason\": null, \"down_age_s\": null, \"out_in_s\": null", stdout);
            }
            if (mb->hold_until_ms > now_ms)
                printf(", \"hold_left_s\": %" PRIu64,
                       (uint64_t)((mb->hold_until_ms - now_ms + UINT64_C(999)) / UINT64_C(1000)));
            else
                fputs(", \"hold_left_s\": null", stdout);
            if (mb->replaced_by)
                printf(", \"replaced_by\": %" PRIu32, mb->replaced_by);
            else
                fputs(", \"replaced_by\": null", stdout);
            printf("}%s\n", i + 1 < m.nmembers ? "," : "");
        }
        fputs("  ],\n", stdout);
    } else {
        fputs("],\n", stdout);
    }

    printf("  \"volumes_count\": %" PRIu32 ",\n", have_meta ? m.nvolumes : 0u);
    printf("  \"users_count\": %" PRIu32 ",\n", have_meta ? m.nusers : 0u);
    if (st->ntr >= CL_TR_N) {
        printf("  \"transfers\": {\"started\": %" PRIu64 ", \"done\": %" PRIu64 ", \"timed_out\": %" PRIu64
               ", \"cancelled\": %" PRIu64 ", \"fell_back\": %" PRIu64 ", \"balance\": %" PRIu64
               ", \"drains_timed_out\": %" PRIu64 ", \"resumed_blind\": %" PRIu64 ", \"ready\": %" PRIu64
               ", \"cuts\": %" PRIu64 "},\n",
               st->tr[CL_TR_STARTED], st->tr[CL_TR_DONE], st->tr[CL_TR_TIMEDOUT], st->tr[CL_TR_CANCELLED],
               st->tr[CL_TR_FALLBACK], st->tr[CL_TR_BALANCE], st->tr[CL_TR_DRAIN_TIMEDOUT], st->tr[CL_TR_BLIND],
               st->tr[CL_TR_READY], st->tr[CL_TR_CUTS]);
        printf("  \"moves\": {\"started\": %" PRIu64 ", \"done\": %" PRIu64 ", \"cancelled\": %" PRIu64 "}\n",
               st->tr[CL_TR_MV_STARTED], st->tr[CL_TR_MV_DONE], st->tr[CL_TR_MV_CANCELLED]);
    } else {
        fputs("  \"transfers\": null,\n", stdout);
        fputs("  \"moves\": null\n", stdout);
    }
    fputs("}\n", stdout);

    health_summary_free(&hs);
    meta_free(&m);
}

/* View 2: `tsdb cluster status volumes [--json] PEER` */
static int print_status_volumes(const struct cluster_status *st, int json)
{
    struct meta_state m;
    meta_init(&m);
    int have_meta = st->image_len && meta_snapshot_decode(&m, st->image, st->image_len) == META_OK;

    if (json) {
        char u[33] = "";
        if (have_meta)
            hex16(m.uuid, u);
        fputs("{\n", stdout);
        fputs("  \"view\": \"volumes\",\n", stdout);
        fputs("  \"cluster_uuid\": ", stdout);
        json_str_or_null(stdout, have_meta ? u : NULL);
        printf(",\n  \"leader\": %" PRIu32 ",\n", st->leader);
        printf("  \"term\": %" PRIu64 ",\n", st->term);
        printf("  \"applied\": %" PRIu64 ",\n", st->applied);
        fputs("  \"volumes\": [", stdout);
        if (have_meta && m.nvolumes > 0) {
            fputc('\n', stdout);
            for (uint32_t i = 0; i < m.nvolumes; i++) {
                print_volume_json(st, &m, &m.volumes[i], "    ");
                printf("%s\n", i + 1 < m.nvolumes ? "," : "");
            }
            fputs("  ]\n", stdout);
        } else {
            fputs("]\n", stdout);
        }
        fputs("}\n", stdout);
        meta_free(&m);
        return 0;
    }

    if (!have_meta || m.nvolumes == 0) {
        puts("no volumes");
        meta_free(&m);
        return 0;
    }

    printf("%-4s %-14s %-11s %-6s %-5s %-11s %-8s %-11s %-18s %s\n", "vol", "name", "red", "leader", "epoch", "isr",
           "margins", "health", "rebuild", "settle");
    for (uint32_t i = 0; i < m.nvolumes; i++) {
        const struct meta_volume *v = &m.volumes[i];
        struct cl_vol_view vv;
        compute_vol_view(st, &m, v, &vv);

        char red[24], lbuf[16], isr[64], marg[24], rbuf[64], sbuf[32];
        if (v->redundancy == META_RED_EC)
            snprintf(red, sizeof red, "ec=%u+%u", v->ec_k, v->ec_m);
        else
            snprintf(red, sizeof red, "replicas=%" PRIu32, v->nrep);
        if (v->leader)
            snprintf(lbuf, sizeof lbuf, "%" PRIu32, v->leader);
        else
            snprintf(lbuf, sizeof lbuf, "-");

        size_t off = 0;
        if (v->nisr == 0) {
            snprintf(isr, sizeof isr, "-");
        } else {
            isr[0] = '\0';
            for (uint32_t k = 0; k < v->nisr && off + 1 < sizeof isr; k++) {
                int n = snprintf(isr + off, sizeof isr - off, "%s%" PRIu32, k ? "," : "", v->isr[k]);
                if (n > 0)
                    off += (size_t)n < sizeof isr - off ? (size_t)n : sizeof isr - off - 1;
            }
        }
        if (vv.young_na && vv.settled_na)
            snprintf(marg, sizeof marg, "-/-");
        else if (vv.young_na)
            snprintf(marg, sizeof marg, "-/%d", vv.settled_margin);
        else if (vv.settled_na)
            snprintf(marg, sizeof marg, "%d/-", vv.young_margin);
        else
            snprintf(marg, sizeof marg, "%d/%d", vv.young_margin, vv.settled_margin);

        if (!vv.rebuild_active) {
            snprintf(rbuf, sizeof rbuf, "-");
        } else if (vv.nrebuild_entries > 0) {
            char b1[20], b2[20];
            fmt_bytes(vv.rebuild_bytes_done, b1, sizeof b1);
            fmt_bytes(vv.rebuild_bytes_total, b2, sizeof b2);
            snprintf(rbuf, sizeof rbuf, "%s/%s%s", b1, b2, vv.rebuild_stalled ? "(stalled)" : "");
        } else {
            snprintf(rbuf, sizeof rbuf, "fill:%" PRIu32, vv.nfills_active);
        }

        if (vv.settle_keys_waiting == 0)
            snprintf(sbuf, sizeof sbuf, "0");
        else
            snprintf(sbuf, sizeof sbuf, "%" PRIu32 "(%" PRIu64 "s)", vv.settle_keys_waiting, vv.settle_oldest_wait_s);

        printf("%-4" PRIu32 " %-14s %-11s %-6s %-5" PRIu64 " %-11s %-8s %-11s %-18s %s\n", v->number, v->name, red,
               lbuf, v->epoch, isr, marg, vv.health, rbuf, sbuf);
    }
    meta_free(&m);
    return 0;
}

/* Resolve volume V by exact name first, then numeric volume number. */
static const struct meta_volume *find_vol_arg(const struct meta_state *m, const char *arg)
{
    for (uint32_t i = 0; i < m->nvolumes; i++)
        if (strcmp(m->volumes[i].name, arg) == 0)
            return &m->volumes[i];
    if (isdigit((unsigned char)arg[0])) {
        char *end;
        unsigned long v = strtoul(arg, &end, 10);
        if (!*end && v > 0 && v <= UINT32_MAX)
            return meta_volume(m, (uint32_t)v);
    }
    return NULL;
}

/* View 3: `tsdb cluster status volume V [--json] PEER` */
static int print_status_volume(const struct cluster_status *st, const char *vol_arg, int json)
{
    struct meta_state m;
    meta_init(&m);
    int have_meta = st->image_len && meta_snapshot_decode(&m, st->image, st->image_len) == META_OK;
    const struct meta_volume *v = have_meta ? find_vol_arg(&m, vol_arg) : NULL;
    if (!v) {
        fprintf(stderr, "tsdb cluster status volume: no such volume: %s\n", vol_arg);
        meta_free(&m);
        return 1;
    }

    if (json) {
        char u[33];
        hex16(m.uuid, u);
        fputs("{\n", stdout);
        fputs("  \"view\": \"volume\",\n", stdout);
        printf("  \"cluster_uuid\": \"%s\",\n", u);
        printf("  \"leader\": %" PRIu32 ",\n", st->leader);
        printf("  \"term\": %" PRIu64 ",\n", st->term);
        printf("  \"applied\": %" PRIu64 ",\n", st->applied);
        fputs("  \"volume\":\n", stdout);
        print_volume_json(st, &m, v, "  ");
        fputs("\n}\n", stdout);
        meta_free(&m);
        return 0;
    }

    struct cl_vol_view vv;
    compute_vol_view(st, &m, v, &vv);
    char vu[33];
    hex16(v->uuid, vu);
    if (v->redundancy == META_RED_EC)
        printf("volume %" PRIu32 " name %s uuid %s health %s redundancy ec=%u+%u\n", v->number, v->name, vu, vv.health,
               v->ec_k, v->ec_m);
    else
        printf("volume %" PRIu32 " name %s uuid %s health %s redundancy replicas=%" PRIu32 "\n", v->number, v->name, vu,
               vv.health, v->nrep);

    printf("leader %" PRIu32 " preferred %" PRIu32 " epoch %" PRIu64 " min_isr %" PRIu32 " isr", v->leader,
           v->nrep ? v->rep[0].node : 0u, v->epoch, v->min_isr);
    for (uint32_t k = 0; k < v->nisr; k++)
        printf("%s%" PRIu32, k ? "," : " ", v->isr[k]);
    printf("%s isr_version %" PRIu64 " set_version %" PRIu64 "\n", v->nisr ? "" : " -", v->isr_version, v->set_version);

    printf("margins young ");
    if (vv.young_na)
        fputs("-", stdout);
    else
        printf("%d", vv.young_margin);
    printf(" settled ");
    if (vv.settled_na)
        fputs("-", stdout);
    else
        printf("%d", vv.settled_margin);
    printf(" settled_state %s rack_survivable %s\n", vv.settled_state, vv.rack_survivable ? "yes" : "no");

    if (v->nstripe > 0) {
        printf("stripe");
        for (uint32_t p = 0; p < v->nstripe && p < META_STRIPE_MAX; p++)
            printf("%s%" PRIu32 "%s", p ? "," : " ", v->stripe[p],
                   v->stripe_pos[p].state == META_STRIPE_FILLING ? "(filling)" : "");
        printf("%s stripe_version %" PRIu64 " gc_suspended %u mixed_class %d\n", v->nstripe ? "" : " -",
               v->stripe_version, v->gc_suspended, vv.mixed_class);
    }

    if (v->conv.phase != META_CONV_NONE) {
        char ctgt[32], corig[32];
        if (v->conv.target_redundancy == META_RED_EC)
            snprintf(ctgt, sizeof ctgt, "ec=%u+%u", v->conv.target_k, v->conv.target_m);
        else
            snprintf(ctgt, sizeof ctgt, "replicas=%" PRIu32, v->conv.target_replicas);
        if (v->conv.orig_redundancy == META_RED_EC)
            snprintf(corig, sizeof corig, "ec=%u+%u", v->conv.orig_k, v->conv.orig_m);
        else
            snprintf(corig, sizeof corig, "replicas=%" PRIu32, v->conv.orig_replicas);
        printf("conversion phase %s target %s orig %s target_replicas %" PRIu32 " new_stripe_version %" PRIu64
               " old_objects ",
               meta_conv_phase_name(v->conv.phase), ctgt, corig, v->conv.target_replicas, v->conv.new_stripe_version);
        if (vv.conv_old_known)
            printf("%" PRIu64 "\n", vv.conv_old_objs);
        else
            puts("-");
    }

    for (uint32_t k = 0; k < v->nrep; k++) {
        printf("replica node %" PRIu32 " rid %016" PRIx64 " open_gen %" PRIu64 " learner %u", v->rep[k].node,
               v->rep[k].rid, v->rep[k].open_gen, (unsigned)v->rep[k].learner);
        if (v->rep[k].replaces)
            printf(" replaces %" PRIu32, v->rep[k].replaces);
        const struct cluster_heard *h = find_heard(st, v->rep[k].node);
        for (uint32_t j = 0; h && j < h->nvols; j++) {
            if (h->vols[j].v.volume != v->number)
                continue;
            const struct cluster_vol_status *vs = &h->vols[j];
            printf(" role %s report_health %s epoch %" PRIu64 " domain %s local_fault_s %" PRIu64
                   " fenced_age_ms %" PRIu64,
                   vol_report_role_name(vs->v.role), vol_report_health_name(vs->v.health), vs->v.epoch,
                   vs->v.domain[0] ? vs->v.domain : "-", vs->local_fault_s, vs->v.fenced_age_ms);
            break;
        }
        printf("\n");
    }

    if (v->redundancy == META_RED_EC) {
        for (uint32_t p = 0; p < v->nstripe && p < META_STRIPE_MAX; p++) {
            if (v->stripe_pos[p].state != META_STRIPE_FILLING)
                continue;
            const struct cluster_fill_report *fr = NULL;
            for (uint32_t i = 0; i < st->nheard && !fr; i++) {
                if (st->heard[i].id != v->stripe[p])
                    continue;
                for (uint32_t fi = 0; fi < st->heard[i].nfills; fi++) {
                    const struct cluster_fill_report *c = &st->heard[i].fills[fi];
                    if (c->volume == v->number && c->pos == p && c->version == v->stripe_version) {
                        fr = c;
                        break;
                    }
                }
            }
            printf("fill pos %" PRIu32 " node %" PRIu32 " prev %" PRIu32 " version %" PRIu64 " done %" PRIu64 "/%" PRIu64
                   " whole %u\n",
                   p, v->stripe[p], v->stripe_pos[p].prev, v->stripe_version, fr ? fr->done : 0, fr ? fr->total : 0,
                   fr ? fr->whole : 0u);
        }
    }

    int any_rb = 0;
    for (uint32_t i = 0; i < st->nheard; i++) {
        const struct cluster_heard *h = &st->heard[i];
        for (uint32_t j = 0; j < h->nprogress_vols; j++) {
            const struct creport_vol_progress *vp = &h->progress_vols[j];
            if (vp->volume != v->number || vp->role == CREPORT_REBUILD_NONE)
                continue;
            any_rb = 1;
            printf("rebuild node %" PRIu32 " role %s done %" PRIu64 "/%" PRIu64 " stalled %u started_ms %" PRIu64
                   " last_progress_ms %" PRIu64 "\n",
                   h->id, creport_rebuild_role_name(vp->role), vp->bytes_done, vp->bytes_total, (unsigned)vp->stalled,
                   vp->started_ms, vp->last_progress_ms);
        }
    }
    if (!any_rb && vv.nfills_active == 0)
        puts("rebuild none");

    printf("settle keys_waiting %" PRIu32 " oldest_wait_s %" PRIu64 " young_scrub_age_s %" PRIu64 "\n",
           vv.settle_keys_waiting, vv.settle_oldest_wait_s, vv.young_scrub_age_s);

    if (vv.nwarnings > 0) {
        fputs("warnings", stdout);
        for (uint32_t k = 0; k < vv.nwarnings; k++)
            printf("%s%s", k ? "," : " ", vv.warnings[k]);
        fputc('\n', stdout);
    }

    meta_free(&m);
    return 0;
}

/* View 4: `tsdb cluster status disks [--json] PEER` (§15.4 table) */
static int print_status_disks(const struct cluster_status *st, int json)
{
    struct meta_state m;
    meta_init(&m);
    int have_meta = st->image_len && meta_snapshot_decode(&m, st->image, st->image_len) == META_OK;
    uint32_t warn_pct = (have_meta && m.initialised) ? m.set.young_warn_pct : 75u;
    uint32_t move_pct = (have_meta && m.initialised) ? m.set.young_move_pct : 80u;
    uint32_t high_pct = (have_meta && m.initialised) ? m.set.young_high_pct : 90u;

    struct cl_disk_summary ds;
    collect_disks(st, &m, have_meta, &ds);

    if (json) {
        fputs("{\n", stdout);
        fputs("  \"view\": \"disks\",\n", stdout);
        printf("  \"reported\": %s,\n", ds.nitems > 0 ? "true" : "false");
        printf("  \"chunk_fill_mark_pct\": %" PRIu32 ",\n", ds.chunk_fill_mark_pct);
        fputs("  \"classes\": [", stdout);
        int nc = 0;
        for (int c = META_DISK_NVME; c <= META_DISK_HDD; c++) {
            const struct cl_disk_class_agg *a = &ds.cls[c];
            if (a->disks == 0)
                continue;
            int fast = meta_disk_class_fast(c);
            char marks[32];
            if (fast)
                snprintf(marks, sizeof marks, "%" PRIu32 "/%" PRIu32 "/%" PRIu32 "%%", warn_pct, move_pct, high_pct);
            else
                snprintf(marks, sizeof marks, "%" PRIu32 "%%", ds.chunk_fill_mark_pct);
            printf("%s\n    {\"class\": \"%s\", \"disks\": %" PRIu32 ", \"disks_up\": %" PRIu32
                   ", \"disks_down\": %" PRIu32 ", \"disks_out\": %" PRIu32 ", \"disks_destroyed\": %" PRIu32
                   ", \"size_bytes\": %" PRIu64 ", \"young_bytes\": ",
                   nc++ ? "," : "", meta_disk_class_name(c), a->disks, a->disks_up, a->disks_down, a->disks_out,
                   a->disks_destroyed, a->size_bytes);
            if (a->have_usage && (fast || a->has_log_use)) {
                uint64_t sub = status_add_sat(status_add_sat(a->retained_bytes, a->retired_bytes),
                                              status_add_sat(a->local_bytes, a->index_bytes));
                uint64_t yd = a->young_bytes > sub ? a->young_bytes - sub : 0;
                printf("%" PRIu64, yd);
            } else
                fputs("null", stdout);
            fputs(", \"retired_bytes\": ", stdout);
            if (a->have_usage && (fast || a->has_log_use))
                printf("%" PRIu64, a->retired_bytes);
            else
                fputs("null", stdout);
            fputs(", \"index_bytes\": ", stdout);
            if (a->have_usage && (fast || a->has_log_use))
                printf("%" PRIu64, a->index_bytes);
            else
                fputs("null", stdout);
            fputs(", \"chunk_bytes\": ", stdout);
            if (a->have_usage)
                printf("%" PRIu64, a->chunk_bytes);
            else
                fputs("null", stdout);
            fputs(", \"free_bytes\": ", stdout);
            if (a->have_usage)
                printf("%" PRIu64, a->free_bytes);
            else
                fputs("null", stdout);
            printf(", \"marks\": \"%s\"", marks);
            if (fast)
                printf(", \"young_warn_pct\": %" PRIu32 ", \"young_move_pct\": %" PRIu32 ", \"young_high_pct\": %" PRIu32,
                       warn_pct, move_pct, high_pct);
            else
                fputs(", \"young_warn_pct\": null, \"young_move_pct\": null, \"young_high_pct\": null", stdout);
            if (!fast || a->has_chunk_use)
                printf(", \"chunk_mark_pct\": %" PRIu32, ds.chunk_fill_mark_pct);
            else
                fputs(", \"chunk_mark_pct\": null", stdout);
            fputs(", \"days_to_mark\": null}", stdout);
        }
        fputs(nc ? "\n  ],\n" : "],\n", stdout);

        fputs("  \"disks\": [", stdout);
        for (size_t i = 0; i < ds.nitems; i++) {
            const struct cl_disk_item *it = &ds.items[i];
            char sid[33];
            hex16(it->store_id, sid);
            printf("%s\n    {\"node\": %" PRIu32 ", \"store_id\": \"%s\", \"class\": \"%s\", \"uses\": [",
                   i ? "," : "", it->node, sid, meta_disk_class_name(it->disk_class));
            int nu = 0;
            if (it->uses & META_DISK_USE_LOG)
                printf("%s\"log\"", nu++ ? ", " : "");
            if (it->uses & META_DISK_USE_CHUNK)
                printf("%s\"chunk\"", nu++ ? ", " : "");
            printf("], \"state\": \"%s\", \"size_bytes\": %" PRIu64 ", \"sync_us\": %" PRIu64 ", \"young_bytes\": ",
                   meta_store_state_name(it->state), it->size_bytes, it->sync_us);
            if (it->have_usage)
                printf("%" PRIu64 ", \"chunk_bytes\": %" PRIu64 "}", it->young_bytes, it->chunk_bytes);
            else
                fputs("null, \"chunk_bytes\": null}", stdout);
        }
        fputs(ds.nitems ? "\n  ],\n" : "],\n", stdout);

        fputs("  \"warnings\": [", stdout);
        for (size_t i = 0; i < ds.nwarnings; i++) {
            if (i)
                fputs(", ", stdout);
            json_str(stdout, ds.warnings[i]);
        }
        fputs("]\n}\n", stdout);

        disk_summary_free(&ds);
        meta_free(&m);
        return 0;
    }

    if (ds.nitems == 0) {
        puts("no disks reported");
        disk_summary_free(&ds);
        meta_free(&m);
        return 0;
    }

    printf("%-6s %-6s %-8s %-7s %-8s %-7s %-8s %-8s %-11s %s\n", "class", "disks", "size", "young", "retired", "index",
           "chunks", "free", "marks", "days to mark");
    for (int c = META_DISK_NVME; c <= META_DISK_HDD; c++) {
        const struct cl_disk_class_agg *a = &ds.cls[c];
        if (a->disks == 0)
            continue;
        int fast = meta_disk_class_fast(c);
        char s_sz[20], s_y[20], s_ret[20], s_ix[20], s_c[20], s_f[20], marks[24];
        fmt_bytes(a->size_bytes, s_sz, sizeof s_sz);
        if (a->have_usage && (fast || a->has_log_use)) {
            uint64_t sub = status_add_sat(status_add_sat(a->retained_bytes, a->retired_bytes),
                                          status_add_sat(a->local_bytes, a->index_bytes));
            uint64_t yd = a->young_bytes > sub ? a->young_bytes - sub : 0;
            fmt_bytes(yd, s_y, sizeof s_y);
            fmt_bytes(a->retired_bytes, s_ret, sizeof s_ret);
            fmt_bytes(a->index_bytes, s_ix, sizeof s_ix);
        } else {
            snprintf(s_y, sizeof s_y, "-");
            snprintf(s_ret, sizeof s_ret, "-");
            snprintf(s_ix, sizeof s_ix, "-");
        }
        if (a->have_usage) {
            fmt_bytes(a->chunk_bytes, s_c, sizeof s_c);
            fmt_bytes(a->free_bytes, s_f, sizeof s_f);
        } else {
            snprintf(s_c, sizeof s_c, "-");
            snprintf(s_f, sizeof s_f, "-");
        }
        if (fast)
            snprintf(marks, sizeof marks, "%" PRIu32 "/%" PRIu32 "/%" PRIu32 "%%", warn_pct, move_pct, high_pct);
        else
            snprintf(marks, sizeof marks, "%" PRIu32 "%%", ds.chunk_fill_mark_pct);
        printf("%-6s %-6" PRIu32 " %-8s %-7s %-8s %-7s %-8s %-8s %-11s %s\n", meta_disk_class_name(c), a->disks, s_sz,
               s_y, s_ret, s_ix, s_c, s_f, marks, "-");
    }
    for (size_t i = 0; i < ds.nwarnings; i++)
        printf("warn %s\n", ds.warnings[i]);

    disk_summary_free(&ds);
    meta_free(&m);
    return 0;
}

static const char *zpool_health_name(const char *status)
{
    if (!status || !strcmp(status, "uninitialised"))
        return "UNAVAIL";
    if (!strcmp(status, "critical"))
        return "FAULTED";
    if (!strcmp(status, "degraded"))
        return "DEGRADED";
    return "ONLINE";
}

static const char *zpool_member_state(const struct meta_member *mb, uint64_t now_ms)
{
    switch (mb->state) {
    case META_UP:
        return "ONLINE";
    case META_DOWN:
        return mb->hold_until_ms > now_ms ? "OFFLINE" : "UNAVAIL";
    case META_DRAINING:
        return "DRAINING";
    case META_OUT:
        return "OFFLINE";
    case META_DESTROYED:
        return "FAULTED";
    default:
        return "UNKNOWN";
    }
}

static const char *zpool_store_state(uint8_t st)
{
    switch (st) {
    case META_STORE_UP:
        return "ONLINE";
    case META_STORE_DOWN:
        return "UNAVAIL";
    case META_STORE_OUT:
        return "OFFLINE";
    case META_STORE_DESTROYED:
        return "FAULTED";
    default:
        return "UNKNOWN";
    }
}

static const char *zpool_vol_state(const char *health)
{
    if (!health || !strcmp(health, "ok"))
        return "ONLINE";
    if (!strcmp(health, "degraded") || !strcmp(health, "damaged"))
        return "DEGRADED";
    if (!strcmp(health, "unavailable"))
        return "UNAVAIL";
    return "FAULTED";
}

/* `tsdb cluster status PEER --tree` (`-t`): zpool-style indented tree of cluster, nodes, disks, and volumes. */
static void print_status_tree(const struct cluster_status *st)
{
    struct meta_state m;
    meta_init(&m);
    int have_meta = st->image_len && meta_snapshot_decode(&m, st->image, st->image_len) == META_OK;
    uint64_t now_ms = status_now_ms(st);

    struct cl_quorum_info qi;
    compute_quorum(st, &m, have_meta, &qi);

    struct pout_guard g = {0};
    if (have_meta && m.initialised)
        pout_guard_eval(&m, m.set.out_guard_pct, m.set.out_guard_hold_s, now_ms, &g);

    struct cl_health_summary hs;
    compute_health_summary(st, &m, have_meta, &qi, &g, &hs);

    const char *zstate = zpool_health_name(hs.status);
    char u[33] = "-";
    if (have_meta && m.initialised)
        hex16(m.uuid, u);

    if (have_meta && m.initialised) {
        printf("  cluster: %.12s (%s, quorum %" PRIu32 "/%" PRIu32 ", leader ",
               u, m.mode == META_MODE_SHARED ? "shared" : "replicated", qi.voters_up, qi.nvoters);
        if (st->leader)
            printf("node-%" PRIu32, st->leader);
        else
            fputs("none", stdout);
        printf(", term %" PRIu64 ")\n", st->term);
    } else {
        printf("  cluster: (uninitialised)\n");
    }
    printf("    state: %s\n", zstate);

    if (!have_meta || !m.initialised) {
        puts("   status: Cluster has not been initialised yet.");
        puts("   action: Run `tsdb cluster create ...` or `tsdb cluster init ...`.");
    } else if (hs.ds.nwarnings > 0 || hs.v_deg > 0 || hs.v_unav > 0 || hs.v_lost > 0 || hs.m_down > 0) {
        printf("   status: ");
        int first = 1;
        if (!qi.has_quorum) {
            printf("no Raft quorum (%" PRIu32 "/%" PRIu32 " voters up)", qi.voters_up, qi.nvoters);
            first = 0;
        }
        if (hs.m_down > 0) {
            printf("%s%" PRIu32 " node(s) down", first ? "" : "; ", hs.m_down);
            first = 0;
        }
        if (hs.v_lost > 0) {
            printf("%s%" PRIu32 " volume(s) lost", first ? "" : "; ", hs.v_lost);
            first = 0;
        }
        if (hs.v_unav > 0) {
            printf("%s%" PRIu32 " volume(s) unavailable", first ? "" : "; ", hs.v_unav);
            first = 0;
        }
        if (hs.v_deg > 0) {
            printf("%s%" PRIu32 " volume(s) degraded", first ? "" : "; ", hs.v_deg);
            first = 0;
        }
        if (g.active) {
            printf("%smass-OUT guard active (%" PRIu32 "/%" PRIu32 " down)", first ? "" : "; ", g.ndown, g.non_out);
            first = 0;
        }
        if (first && hs.ds.nwarnings > 0)
            printf("%zu warning(s)", hs.ds.nwarnings);
        putchar('\n');
        for (size_t i = 0; i < hs.ds.nwarnings; i++)
            printf("           - %s\n", hs.ds.warnings[i]);
    } else {
        puts("   status: All members, disks, and volumes are healthy.");
    }

    puts("   config:\n");
    printf("\t%-22s %-9s %-10s %-22s %s\n", "NAME", "STATE", "ROLE", "ADDR/SIZE", "INFO");
    char root_role[24], root_addr[32], root_info[64];
    snprintf(root_role, sizeof root_role, "raft:%" PRIu32 "/%" PRIu32, qi.voters_up, qi.nvoters);
    snprintf(root_addr, sizeof root_addr, "quorum:%s", qi.has_quorum ? "yes" : "no");
    snprintf(root_info, sizeof root_info, "%" PRIu32 " nodes, %" PRIu32 " volumes",
             have_meta ? m.nmembers : 0u, have_meta ? m.nvolumes : 0u);
    printf("\t%-22s %-9s %-10s %-22s %s\n", "cluster", zstate, root_role, root_addr, root_info);

    if (have_meta) {
        for (uint32_t i = 0; i < m.nmembers; i++) {
            const struct meta_member *mb = &m.members[i];
            int is_voter = 0;
            for (uint32_t vi = 0; vi < qi.nvoters; vi++)
                if (qi.voters[vi] == mb->id)
                    is_voter = 1;
            const char *mrole = (st->leader == mb->id) ? "leader"
                                : is_voter             ? "voter"
                                                       : "watcher";
            char nname[32], ninfo[128];
            snprintf(nname, sizeof nname, "  node-%" PRIu32, mb->id);
            size_t off = 0;
            int w = snprintf(ninfo, sizeof ninfo, "role=%s rack=%s",
                             meta_role_name(mb->role), mb->rack[0] ? mb->rack : "-");
            if (w > 0)
                off += (size_t)w < sizeof ninfo ? (size_t)w : sizeof ninfo - 1;
            if (mb->hold_until_ms > now_ms && off + 1 < sizeof ninfo) {
                uint64_t hl = (mb->hold_until_ms - now_ms + UINT64_C(999)) / UINT64_C(1000);
                w = snprintf(ninfo + off, sizeof ninfo - off, " hold=%" PRIu64 "s", hl);
                if (w > 0)
                    off += (size_t)w < sizeof ninfo - off ? (size_t)w : sizeof ninfo - off - 1;
            }
            if (mb->replaced_by && off + 1 < sizeof ninfo) {
                w = snprintf(ninfo + off, sizeof ninfo - off, " replaced_by=node-%" PRIu32, mb->replaced_by);
                if (w > 0)
                    off += (size_t)w < sizeof ninfo - off ? (size_t)w : sizeof ninfo - off - 1;
            }
            printf("\t%-22s %-9s %-10s %-22s %s\n", nname, zpool_member_state(mb, now_ms), mrole,
                   mb->peer[0] ? mb->peer : mb->addr, ninfo);

            for (size_t j = 0; j < hs.ds.nitems; j++) {
                const struct cl_disk_item *d = &hs.ds.items[j];
                if (d->node != mb->id)
                    continue;
                char sid[33], dname[32], dsz[24], dinfo[64];
                hex16(d->store_id, sid);
                snprintf(dname, sizeof dname, "    %s:%.8s", meta_disk_class_name(d->disk_class), sid);
                const char *uses = (d->uses == META_DISK_USE_ALL)     ? "log,chunk"
                                   : (d->uses == META_DISK_USE_LOG)   ? "log"
                                   : (d->uses == META_DISK_USE_CHUNK) ? "chunk"
                                                                      : "-";
                if (d->size_bytes)
                    fmt_bytes(d->size_bytes, dsz, sizeof dsz);
                else
                    snprintf(dsz, sizeof dsz, "-");
                snprintf(dinfo, sizeof dinfo, "sync=%" PRIu64 "us", d->sync_us);
                printf("\t%-22s %-9s %-10s %-22s %s\n", dname, zpool_store_state(d->state), uses, dsz, dinfo);
            }
        }
    }

    if (have_meta && m.nvolumes > 0) {
        puts("\n  volumes:\n");
        printf("\t%-16s %-9s %-11s %-8s %-12s %-8s %s\n",
               "NAME", "STATE", "REDUNDANCY", "LEADER", "ISR", "MARGINS", "DETAIL");
        for (uint32_t i = 0; i < m.nvolumes; i++) {
            const struct meta_volume *v = &m.volumes[i];
            struct cl_vol_view vv;
            compute_vol_view(st, &m, v, &vv);
            char red[24], lbuf[16], isr[64], marg[24], det[96];
            if (v->redundancy == META_RED_EC)
                snprintf(red, sizeof red, "ec=%u+%u", v->ec_k, v->ec_m);
            else
                snprintf(red, sizeof red, "replicas=%" PRIu32, v->nrep);
            if (v->leader)
                snprintf(lbuf, sizeof lbuf, "node-%" PRIu32, v->leader);
            else
                snprintf(lbuf, sizeof lbuf, "-");
            if (v->nisr == 0) {
                snprintf(isr, sizeof isr, "-");
            } else {
                size_t ioff = 0;
                isr[0] = '\0';
                for (uint32_t k = 0; k < v->nisr && ioff + 1 < sizeof isr; k++) {
                    int n = snprintf(isr + ioff, sizeof isr - ioff, "%s%" PRIu32, k ? "," : "", v->isr[k]);
                    if (n > 0)
                        ioff += (size_t)n < sizeof isr - ioff ? (size_t)n : sizeof isr - ioff - 1;
                }
            }
            if (vv.young_na && vv.settled_na)
                snprintf(marg, sizeof marg, "-/-");
            else if (vv.young_na)
                snprintf(marg, sizeof marg, "-/%d", vv.settled_margin);
            else if (vv.settled_na)
                snprintf(marg, sizeof marg, "%d/-", vv.young_margin);
            else
                snprintf(marg, sizeof marg, "%d/%d", vv.young_margin, vv.settled_margin);

            if (vv.rebuild_active)
                snprintf(det, sizeof det, "epoch=%" PRIu64 " rebuilding%s", v->epoch,
                         vv.rebuild_stalled ? "(stalled)" : "");
            else if (v->conv.phase != META_CONV_NONE)
                snprintf(det, sizeof det, "epoch=%" PRIu64 " converting:%s", v->epoch,
                         meta_conv_phase_name(v->conv.phase));
            else
                snprintf(det, sizeof det, "epoch=%" PRIu64, v->epoch);

            printf("\t%-16s %-9s %-11s %-8s %-12s %-8s %s\n",
                   v->name, zpool_vol_state(vv.health), red, lbuf, isr, marg, det);
        }
    }

    if (hs.v_lost == 0 && hs.v_unav == 0 && hs.v_deg == 0) {
        puts("\n   errors: No known data errors");
    } else {
        printf("\n   errors: %" PRIu32 " lost, %" PRIu32 " unavailable, %" PRIu32 " degraded\n",
               hs.v_lost, hs.v_unav, hs.v_deg);
    }

    health_summary_free(&hs);
    meta_free(&m);
}

/* `tsdb cluster list PEER [-H] [--json]`: zpool list-style one-line summary. */
static int print_cluster_list(const struct cluster_status *st, int script_mode, int json)
{
    struct meta_state m;
    meta_init(&m);
    int have_meta = st->image_len && meta_snapshot_decode(&m, st->image, st->image_len) == META_OK;
    uint64_t now_ms = status_now_ms(st);

    struct cl_quorum_info qi;
    compute_quorum(st, &m, have_meta, &qi);

    struct pout_guard g = {0};
    if (have_meta && m.initialised)
        pout_guard_eval(&m, m.set.out_guard_pct, m.set.out_guard_hold_s, now_ms, &g);

    struct cl_health_summary hs;
    compute_health_summary(st, &m, have_meta, &qi, &g, &hs);

    uint32_t disks_up = 0, disks_total = 0;
    uint64_t total_size = 0, total_alloc = 0, total_free = 0;
    int have_usage = 0;
    for (int c = META_DISK_NVME; c <= META_DISK_HDD; c++) {
        const struct cl_disk_class_agg *a = &hs.ds.cls[c];
        disks_total += a->disks;
        disks_up += a->disks_up;
        total_size = status_add_sat(total_size, a->size_bytes);
        if (a->have_usage) {
            have_usage = 1;
            total_alloc = status_add_sat(total_alloc, status_add_sat(a->young_bytes, a->chunk_bytes));
            total_free = status_add_sat(total_free, a->free_bytes);
        }
    }
    int have_cap = (have_usage && total_size > 0);
    uint32_t cap_pct = 0;
    if (have_cap) {
        uint64_t p = (uint64_t)(((__uint128_t)total_alloc * 100u) / total_size);
        cap_pct = p > 100 ? 100 : (uint32_t)p;
    }

    const char *zhealth = zpool_health_name(hs.status);
    char u[33] = "";
    if (have_meta && m.initialised)
        hex16(m.uuid, u);

    if (json) {
        fputs("{\n", stdout);
        fputs("  \"view\": \"list\",\n", stdout);
        fputs("  \"cluster_uuid\": ", stdout);
        json_str_or_null(stdout, u[0] ? u : NULL);
        printf(",\n  \"health\": \"%s\",\n", zhealth);
        printf("  \"health_detail\": \"%s\",\n", hs.status);
        printf("  \"nodes_up\": %" PRIu32 ",\n", hs.m_up);
        printf("  \"nodes_total\": %" PRIu32 ",\n", have_meta ? m.nmembers : 0u);
        printf("  \"disks_up\": %" PRIu32 ",\n", disks_up);
        printf("  \"disks_total\": %" PRIu32 ",\n", disks_total);
        printf("  \"volumes_ok\": %" PRIu32 ",\n", hs.v_ok);
        printf("  \"volumes_total\": %" PRIu32 ",\n", have_meta ? m.nvolumes : 0u);
        printf("  \"size_bytes\": %" PRIu64 ",\n", total_size);
        if (have_usage) {
            printf("  \"alloc_bytes\": %" PRIu64 ",\n", total_alloc);
            printf("  \"free_bytes\": %" PRIu64 ",\n", total_free);
        } else {
            fputs("  \"alloc_bytes\": null,\n", stdout);
            fputs("  \"free_bytes\": null,\n", stdout);
        }
        if (have_cap)
            printf("  \"cap_pct\": %" PRIu32 "\n", cap_pct);
        else
            fputs("  \"cap_pct\": null\n", stdout);
        fputs("}\n", stdout);
    } else {
        char cname[16], nbuf[24], dbuf[24], vbuf[24], sbuf[20], abuf[20], fbuf[20], cbuf[16];
        if (u[0])
            snprintf(cname, sizeof cname, "%.12s", u);
        else
            snprintf(cname, sizeof cname, "-");
        snprintf(nbuf, sizeof nbuf, "%" PRIu32 "/%" PRIu32, hs.m_up, have_meta ? m.nmembers : 0u);
        snprintf(dbuf, sizeof dbuf, "%" PRIu32 "/%" PRIu32, disks_up, disks_total);
        snprintf(vbuf, sizeof vbuf, "%" PRIu32 "/%" PRIu32, hs.v_ok, have_meta ? m.nvolumes : 0u);
        if (total_size > 0)
            fmt_bytes(total_size, sbuf, sizeof sbuf);
        else
            snprintf(sbuf, sizeof sbuf, "-");
        if (have_usage) {
            fmt_bytes(total_alloc, abuf, sizeof abuf);
            fmt_bytes(total_free, fbuf, sizeof fbuf);
        } else {
            snprintf(abuf, sizeof abuf, "-");
            snprintf(fbuf, sizeof fbuf, "-");
        }
        if (have_cap)
            snprintf(cbuf, sizeof cbuf, "%" PRIu32 "%%", cap_pct);
        else
            snprintf(cbuf, sizeof cbuf, "-");

        if (script_mode) {
            printf("%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\n", cname, nbuf, dbuf, vbuf, sbuf, abuf, fbuf, cbuf, zhealth);
        } else {
            printf("%-13s %-6s %-6s %-8s %-9s %-9s %-9s %-5s %s\n",
                   "CLUSTER", "NODES", "DISKS", "VOLUMES", "SIZE", "ALLOC", "FREE", "CAP", "HEALTH");
            printf("%-13s %-6s %-6s %-8s %-9s %-9s %-9s %-5s %s\n",
                   cname, nbuf, dbuf, vbuf, sbuf, abuf, fbuf, cbuf, zhealth);
        }
    }

    health_summary_free(&hs);
    meta_free(&m);
    return 0;
}

/* ------------------------------------------------------------------ verb table & execution context */

enum {
    CL_VF_LOCAL = 1u << 0,              /* handled locally without --secret-file or RPC (secret, user) */
    CL_VF_PRINT_ERR_BODY = 1u << 1,     /* print leader's error reply body on non-zero rc */
    CL_VF_SECRET_IN_ENCODE = 1u << 2,   /* encoder needs ctx->secret loaded first (volume gc resume) */
    CL_VF_RAW_ARGS = 1u << 3,           /* subcommand parses raw_argc/raw_argv directly (user) */
};

enum cl_status_view {
    CL_VIEW_SUMMARY = 0,
    CL_VIEW_VOLUMES = 1,
    CL_VIEW_VOLUME = 2,
    CL_VIEW_DISKS = 3,
};

struct cl_verb;

struct cl_ctx {
    const struct cl_verb *verb;
    int raw_argc;
    char **raw_argv;

    const char *pos[48]; /* positional arguments after verb words */
    int npos;

    const char *secret_file;
    uint8_t secret[CLUSTER_SECRET_MAX];
    size_t slen;

    const char *peer;
    char resolved_peer[META_ADDR_MAX + 1];
    char target[META_ADDR_MAX + 1]; /* updated on NOTLEADER follow */
    int op;

    /* init */
    struct meta_settings init_s;
    int init_mode;
    const char *superuser;
    const char *pwfile;

    /* volume add */
    uint32_t replicas;
    uint32_t ec_k, ec_m;
    const char *sh_path;
    const char *sh_export;
    const char *sh_fstype;
    const char *sh_group;

    /* volume move / volume redundancy / node hold / node drain / node replace */
    uint32_t mv_from, mv_to, mv_flags, mv_pos, mv_dead;
    const char *mv_who;
    int have_pos;
    uint32_t red_flags;
    uint32_t hold_for_s, hold_flags, drain_flags, repl_flags;
    int have_hold_for;

    /* status / settings / balance */
    int status_view;
    int json;
    int tree;
    int script_mode;
    size_t get_keys[48];
    int get_nkeys;
    int get_all;
    const char *vol_arg;
    uint64_t set_ver;
    int have_set_ver;
    uint32_t bal_flags;
    uint32_t salvage_flags;
    uint32_t disk_replace_flags;
    char salvage_dir[META_BACKUP_DIR_MAX];
    uint8_t salvage_has_uuid;
    uint8_t salvage_uuid[16];

    /* upgrade check / finish / node prepare */
    const char *upg_to;
    struct tsdb_compat_triple upg_triple;
    uint32_t upg_level;
    char upg_build[CLUSTER_BUILD_MAX + 1];
    uint32_t upg_without[CLUSTER_UPGRADE_WITHOUT_MAX];
    uint32_t upg_nwithout;
    uint32_t prep_for_s;
    int have_prep_for;
    int prep_cancel;
    /* backup */
    const char *backup_dir;
    const char *backup_volumes;
    int have_backup_volumes;
    uint32_t backup_wait_s;
    int have_backup_uuid;
    uint8_t backup_uuid[16];
    /* restore-data */
    struct cluster_restore_req restore_req;
};

typedef int (*cl_parse_flag_fn)(struct cl_ctx *ctx, int argc, char **argv, int *idx);
typedef int (*cl_encode_fn)(struct cl_ctx *ctx, uint8_t *req, size_t cap, size_t *req_len);
typedef int (*cl_print_fn)(struct cl_ctx *ctx, const uint8_t *reply, size_t len);

struct cl_verb {
    const char *words[3];        /* 1 to 3 words; unused slots NULL */
    int nwords;                  /* 1, 2, or 3 */
    int min_args;                /* minimum positional args after words */
    int max_args;                /* maximum positional args after words (-1 = unlimited) */
    unsigned flags;              /* CL_VF_* */
    int op;                      /* default CLUSTER_OP_* */
    int timeout_ms;              /* RPC timeout (0 = 30000 ms) */
    cl_parse_flag_fn parse_flag; /* returns 1 if consumed, 0 if unknown, -1 on usage error (exit 2) */
    cl_encode_fn encode;         /* returns 0 ok, 1 runtime error (said), 2 usage error (said) */
    cl_print_fn print;           /* returns 0 ok, 1 error */
    const char *help;            /* detailed help for `tsdb cluster help VERB` */
};

/* ---- flag parsers ---- */

static int parse_flag_init(struct cl_ctx *ctx, int argc, char **argv, int *idx)
{
    int i = *idx;
    const char *a = argv[i];
    if (i + 1 >= argc)
        return 0;
    const char *v = argv[i + 1];
    struct meta_settings *s = &ctx->init_s;

    if (!strcmp(a, "--superuser")) {
        ctx->superuser = v;
        *idx = i + 1;
        return 1;
    }
    if (!strcmp(a, "--password-file")) {
        ctx->pwfile = v;
        *idx = i + 1;
        return 1;
    }
    if (!strcmp(a, "--mode")) {
        ctx->init_mode = !strcmp(v, "shared")       ? META_MODE_SHARED
                         : !strcmp(v, "replicated") ? META_MODE_REPLICATED
                                                    : 0;
        if (!ctx->init_mode)
            return cl_usage(), -1;
        *idx = i + 1;
        return 1;
    }
    if (!strcmp(a, "--failover")) {
        s->failover = !strcmp(v, "lease")      ? META_FAILOVER_LEASE
                      : !strcmp(v, "attested") ? META_FAILOVER_ATTESTED
                      : !strcmp(v, "bmc")      ? META_FAILOVER_BMC
                                               : 99;
        if (s->failover == 99)
            return cl_usage(), -1;
        *idx = i + 1;
        return 1;
    }
    if (!strcmp(a, "--read-barrier")) {
        if (strcmp(v, "on") && strcmp(v, "off"))
            return cl_usage(), -1;
        s->read_barrier = !strcmp(v, "on");
        *idx = i + 1;
        return 1;
    }
    if (!strcmp(a, "--log-on-hdd")) {
        if (!strcmp(v, "on") || !strcmp(v, "1"))
            s->log_on_hdd = 1;
        else if (!strcmp(v, "off") || !strcmp(v, "0"))
            s->log_on_hdd = 0;
        else
            return cl_usage(), -1;
        *idx = i + 1;
        return 1;
    }
    if (!strcmp(a, "--balance")) {
        if (!strcmp(v, "on") || !strcmp(v, "1"))
            s->balance = 1;
        else if (!strcmp(v, "off") || !strcmp(v, "0"))
            s->balance = 0;
        else
            return cl_usage(), -1;
        *idx = i + 1;
        return 1;
    }
    if (!strcmp(a, "--leader-balance-s")) {
        char *end;
        unsigned long x = strtoul(v, &end, 10);
        if (!v[0] || !isdigit((unsigned char)v[0]) || *end || x > 86400) {
            fprintf(stderr, "tsdb cluster: --leader-balance-s %s: expected 0 (off) to 86400\n", v);
            return -1;
        }
        s->leader_balance_s = (uint32_t)x;
        *idx = i + 1;
        return 1;
    }
    if (!strcmp(a, "--opening-hold-s") || !strcmp(a, "--repl-retain-down-gb") || !strcmp(a, "--balance-mb-s")) {
        char *end;
        unsigned long x = strtoul(v, &end, 10);
        unsigned long maxv = !strcmp(a, "--opening-hold-s") ? 86400ul : 0x7ffffffful;
        if (!v[0] || !isdigit((unsigned char)v[0]) || *end || x > maxv) {
            fprintf(stderr, "tsdb cluster: %s %s: expected 0 to %lu\n", a, v, maxv);
            return -1;
        }
        if (!strcmp(a, "--opening-hold-s"))
            s->opening_hold_s = (uint32_t)x;
        else if (!strcmp(a, "--repl-retain-down-gb"))
            s->repl_retain_down_gb = (uint32_t)x;
        else
            s->balance_mb_s = (uint32_t)x;
        *idx = i + 1;
        return 1;
    }

    struct {
        const char *flag;
        uint32_t *dst;
    } nums[] = {
        {"--replication", &s->replication},
        {"--min-isr", &s->min_isr},
        {"--node-timeout-ms", &s->node_timeout_ms},
        {"--heartbeat-ms", &s->heartbeat_ms},
        {"--isr-lag-ms", &s->isr_lag_ms},
        {"--rebuild-after-s", &s->rebuild_after_s},
        {"--failstop-out-s", &s->failstop_out_s},
        {"--out-guard-pct", &s->out_guard_pct},
        {"--out-guard-hold-s", &s->out_guard_hold_s},
        {"--young-high-pct", &s->young_high_pct},
        {"--rebuild-concurrency", &s->rebuild_concurrency},
        {"--scrub-days", &s->scrub_days},
        {"--scrub-mb-s", &s->scrub_mb_s},
        {"--scrub-out-count", &s->scrub_out_count},
        {"--young-warn-pct", &s->young_warn_pct},
        {"--young-move-pct", &s->young_move_pct},
        {"--disk-stall-s", &s->disk_stall_s},
        {"--voter-replace-s", &s->voter_replace_s},
        {"--voters", &s->voters},
        {"--volumes-per-server", &s->volumes_per_server},
        {"--lease-s", &s->lease_s},
        {"--lease-ms", &s->lease_ms},
        {"--drift-ppm", &s->drift_ppm},
        {"--unanswered-ms", &s->unanswered_ms},
        {"--commit-interval-ms", &s->commit_interval_ms},
        {"--repl-retain-mb", &s->repl_retain_mb},
        {"--repl-retain-s", &s->repl_retain_s},
        {"--idle-seal-ms", &s->idle_seal_ms},
        {"--rebuild-mb-s", &s->rebuild_mb_s},
        {"--rebuild-max", &s->rebuild_max},
        {"--transfer-wait-ms", &s->transfer_wait_ms},
    };
    for (size_t k = 0; k < sizeof nums / sizeof nums[0]; k++) {
        if (!strcmp(a, nums[k].flag)) {
            if (num(a, v, nums[k].dst) != 0)
                return -1;
            *idx = i + 1;
            return 1;
        }
    }
    return 0;
}

static int parse_flag_node_hold(struct cl_ctx *ctx, int argc, char **argv, int *idx)
{
    int i = *idx;
    if (!strcmp(argv[i], "--release")) {
        ctx->hold_flags |= CLUSTER_HOLD_RELEASE;
        return 1;
    }
    if (!strcmp(argv[i], "--for") && i + 1 < argc) {
        if (dur_s("--for", argv[i + 1], 86400, &ctx->hold_for_s) != 0)
            return -1;
        ctx->have_hold_for = 1;
        *idx = i + 1;
        return 1;
    }
    return 0;
}

static int parse_flag_node_drain(struct cl_ctx *ctx, int argc, char **argv, int *idx)
{
    (void)argc;
    if (!strcmp(argv[*idx], "--cancel")) {
        ctx->drain_flags |= CLUSTER_DRAIN_CANCEL;
        return 1;
    }
    return 0;
}

static int parse_flag_node_replace(struct cl_ctx *ctx, int argc, char **argv, int *idx)
{
    (void)argc;
    if (!strcmp(argv[*idx], "--cancel")) {
        ctx->repl_flags |= CLUSTER_REPLACE_CANCEL;
        return 1;
    }
    return 0;
}

static int parse_flag_volume_add(struct cl_ctx *ctx, int argc, char **argv, int *idx)
{
    int i = *idx;
    if (i + 1 >= argc)
        return 0;
    if (!strcmp(argv[i], "--replicas") || !strcmp(argv[i], "--candidates")) {
        if (num(argv[i], argv[i + 1], &ctx->replicas) != 0)
            return -1;
        *idx = i + 1;
        return 1;
    }
    if (!strcmp(argv[i], "--shared")) {
        ctx->sh_path = argv[i + 1];
        *idx = i + 1;
        return 1;
    }
    if (!strcmp(argv[i], "--export")) {
        ctx->sh_export = argv[i + 1];
        *idx = i + 1;
        return 1;
    }
    if (!strcmp(argv[i], "--fstype")) {
        ctx->sh_fstype = argv[i + 1];
        *idx = i + 1;
        return 1;
    }
    if (!strcmp(argv[i], "--group")) {
        ctx->sh_group = argv[i + 1];
        *idx = i + 1;
        return 1;
    }
    if (!strcmp(argv[i], "--redundancy")) {
        const char *rv = argv[i + 1];
        char *end;
        if (!strncmp(rv, "replicas=", 9)) {
            if (num("--redundancy replicas=", rv + 9, &ctx->replicas) != 0)
                return -1;
            ctx->ec_k = ctx->ec_m = 0;
        } else if (!strncmp(rv, "ec=", 3)) {
            unsigned long k = strtoul(rv + 3, &end, 10), m = 0;
            int ok = end != rv + 3 && *end == '+' && isdigit((unsigned char)rv[3]);
            if (ok) {
                const char *ms = end + 1;
                m = strtoul(ms, &end, 10);
                ok = end != ms && !*end && isdigit((unsigned char)ms[0]);
            }
            if (!ok || k < 1 || k > META_EC_K_MAX || m < 1 || m > META_EC_M_MAX) {
                fprintf(stderr, "tsdb cluster: --redundancy %s: expected ec=K+M with K 1 to %d and M 1 to %d\n", rv,
                        META_EC_K_MAX, META_EC_M_MAX);
                return -1;
            }
            ctx->ec_k = (uint32_t)k;
            ctx->ec_m = (uint32_t)m;
        } else {
            fprintf(stderr, "tsdb cluster: --redundancy %s: expected ec=K+M or replicas=N\n", rv);
            return -1;
        }
        *idx = i + 1;
        return 1;
    }
    return 0;
}

static int parse_flag_volume_move(struct cl_ctx *ctx, int argc, char **argv, int *idx)
{
    int i = *idx;
    if (!strcmp(argv[i], "--log")) {
        ctx->mv_flags |= CLUSTER_MOVE_LOG;
        return 1;
    }
    if (!strcmp(argv[i], "--cancel")) {
        ctx->mv_flags |= CLUSTER_MOVE_CANCEL;
        return 1;
    }
    if (!strcmp(argv[i], "--force")) {
        ctx->mv_flags |= CLUSTER_MOVE_FORCE;
        return 1;
    }
    if (!strcmp(argv[i], "--pos") && i + 1 < argc) {
        char *end;
        const char *pv = argv[i + 1];
        unsigned long p = strtoul(pv, &end, 10);
        if (!pv[0] || !isdigit((unsigned char)pv[0]) || *end || p >= META_STRIPE_MAX) {
            fprintf(stderr, "tsdb cluster volume move: --pos %s: expected 0 to %d\n", pv, META_STRIPE_MAX - 1);
            return -1;
        }
        ctx->mv_pos = (uint32_t)p;
        ctx->have_pos = 1;
        *idx = i + 1;
        return 1;
    }
    if ((!strcmp(argv[i], "--from") || !strcmp(argv[i], "--to") || !strcmp(argv[i], "--dead")) && i + 1 < argc) {
        uint32_t *dst = !strcmp(argv[i], "--from") ? &ctx->mv_from : !strcmp(argv[i], "--to") ? &ctx->mv_to : &ctx->mv_dead;
        if (num(argv[i], argv[i + 1], dst) != 0)
            return -1;
        *idx = i + 1;
        return 1;
    }
    if (!strcmp(argv[i], "--who") && i + 1 < argc) {
        ctx->mv_who = argv[i + 1];
        *idx = i + 1;
        return 1;
    }
    return 0;
}

static int parse_flag_volume_redundancy(struct cl_ctx *ctx, int argc, char **argv, int *idx)
{
    (void)argc;
    if (!strcmp(argv[*idx], "--cancel")) {
        ctx->red_flags |= CLUSTER_REDUND_CANCEL;
        return 1;
    }
    return 0;
}

static int parse_flag_status(struct cl_ctx *ctx, int argc, char **argv, int *idx)
{
    (void)argc;
    if (!strcmp(argv[*idx], "--json")) {
        ctx->json = 1;
        return 1;
    }
    if (!strcmp(argv[*idx], "-t"))
        return cl_usage(), -1;
    return 0;
}

static int parse_flag_status_summary(struct cl_ctx *ctx, int argc, char **argv, int *idx)
{
    (void)argc;
    if (!strcmp(argv[*idx], "--json")) {
        ctx->json = 1;
        return 1;
    }
    if (!strcmp(argv[*idx], "--tree") || !strcmp(argv[*idx], "-t")) {
        ctx->tree = 1;
        return 1;
    }
    if (argv[*idx][0] == '-')
        return cl_usage(), -1;
    return 0;
}

static int parse_flag_list_get(struct cl_ctx *ctx, int argc, char **argv, int *idx)
{
    (void)argc;
    if (!strcmp(argv[*idx], "--json")) {
        ctx->json = 1;
        return 1;
    }
    if (!strcmp(argv[*idx], "-H")) {
        ctx->script_mode = 1;
        return 1;
    }
    if (argv[*idx][0] == '-')
        return cl_usage(), -1;
    return 0;
}

static int parse_flag_settings_set(struct cl_ctx *ctx, int argc, char **argv, int *idx)
{
    int i = *idx;
    if (!strcmp(argv[i], "--version") && i + 1 < argc) {
        const char *vs = argv[i + 1];
        char *end = NULL;
        errno = 0;
        unsigned long long v = strtoull(vs, &end, 10);
        if (!vs[0] || !isdigit((unsigned char)vs[0]) || *end || errno == ERANGE || v == 0) {
            fprintf(stderr, "tsdb cluster settings set: --version %s: expected a positive integer\n", vs);
            return -1;
        }
        ctx->set_ver = (uint64_t)v;
        ctx->have_set_ver = 1;
        *idx = i + 1;
        return 1;
    }
    return 0;
}

static int parse_flag_balance(struct cl_ctx *ctx, int argc, char **argv, int *idx)
{
    (void)argc;
    if (!strcmp(argv[*idx], "--apply")) {
        ctx->bal_flags |= CLUSTER_BALANCE_APPLY;
        return 1;
    }
    return 0;
}

/* ---- local handlers & request encoders ---- */

static int enc_secret(struct cl_ctx *ctx, uint8_t *req, size_t cap, size_t *req_len)
{
    (void)req;
    (void)cap;
    (void)req_len;
    char err[1024];
    if (cluster_make_secret(ctx->pos[0], err, sizeof err) != 0) {
        fprintf(stderr, "tsdb cluster: %s\n", err);
        return 1;
    }
    printf("wrote a new cluster secret to %s (copy it to every server; tsdbd --cluster-secret-file)\n", ctx->pos[0]);
    return 0;
}

static int enc_user(struct cl_ctx *ctx, uint8_t *req, size_t cap, size_t *req_len)
{
    (void)req;
    (void)cap;
    (void)req_len;
    return cluster_user_cli(ctx->raw_argc, ctx->raw_argv);
}

static int enc_backup_export(struct cl_ctx *ctx, uint8_t *req, size_t cap, size_t *req_len)
{
    (void)req;
    (void)cap;
    (void)req_len;
    return bkexport_cli(ctx->raw_argc - 3, ctx->raw_argv + 3);
}

static int enc_init(struct cl_ctx *ctx, uint8_t *req, size_t cap, size_t *req_len)
{
    (void)cap;
    const struct meta_settings *s = &ctx->init_s;
    if (s->young_warn_pct > s->young_move_pct || s->young_move_pct >= s->young_high_pct) {
        fprintf(stderr,
                "tsdb cluster: --young-warn-pct (%u) <= --young-move-pct (%u) < --young-high-pct (%u) required\n",
                s->young_warn_pct, s->young_move_pct, s->young_high_pct);
        return 2;
    }
    if (s->rebuild_max > 16 || s->transfer_wait_ms < 100 || s->transfer_wait_ms > 60000) {
        fprintf(stderr, "tsdb cluster: --rebuild-max is at most 16, --transfer-wait-ms 100 to 60000\n");
        return 2;
    }
    if (s->heartbeat_ms >= s->node_timeout_ms || s->min_isr > s->replication) {
        fprintf(stderr, "tsdb cluster: --heartbeat-ms must be below --node-timeout-ms, --min-isr at most "
                        "--replication\n");
        return 2;
    }
    /* Check superuser name and password file before INIT so a bad file never leaves an initialised cluster userless. */
    if (ctx->superuser && cluster_user_first_check(ctx->superuser, ctx->pwfile) != 0)
        return 2;
    ctx->peer = ctx->pos[0];
    *req_len = cluster_settings_encode(s, ctx->init_mode, req);
    return 0;
}

static int enc_node_add(struct cl_ctx *ctx, uint8_t *req, size_t cap, size_t *req_len)
{
    (void)cap;
    ctx->peer = ctx->pos[0];
    const char *newpeer = ctx->pos[1];
    size_t n = strlen(newpeer);
    if (n >= META_ADDR_MAX || !strchr(newpeer, ':')) {
        fprintf(stderr, "tsdb cluster: %s: expected host:port\n", newpeer);
        return 2;
    }
    req[0] = (uint8_t)n;
    req[1] = (uint8_t)(n >> 8);
    memcpy(req + 2, newpeer, n);
    *req_len = 2 + n;
    return 0;
}

static int enc_node_hold(struct cl_ctx *ctx, uint8_t *req, size_t cap, size_t *req_len)
{
    (void)cap;
    ctx->peer = ctx->pos[0];
    uint32_t node = 0;
    if (num("NODE", ctx->pos[1], &node) != 0)
        return 2;
    int rel = (ctx->hold_flags & CLUSTER_HOLD_RELEASE) != 0;
    if (rel == ctx->have_hold_for) {
        fprintf(stderr, "tsdb cluster node hold: give exactly one of --for DUR or --release\n");
        return 2;
    }
    *req_len = cluster_node_hold_encode(node, ctx->hold_for_s, ctx->hold_flags, req);
    return 0;
}

static int enc_node_single(struct cl_ctx *ctx, uint8_t *req, size_t cap, size_t *req_len)
{
    (void)cap;
    ctx->peer = ctx->pos[0];
    uint32_t node = 0;
    if (num("NODE", ctx->pos[1], &node) != 0)
        return 2;
    if (ctx->op == CLUSTER_OP_NODE_DRAIN)
        *req_len = cluster_node_drain_encode(node, ctx->drain_flags, req);
    else
        *req_len = cluster_node_op_encode(node, req);
    return 0;
}

static int enc_node_replace(struct cl_ctx *ctx, uint8_t *req, size_t cap, size_t *req_len)
{
    (void)cap;
    ctx->peer = ctx->pos[0];
    uint32_t old_node = 0, new_node = 0;
    if (num("OLD", ctx->pos[1], &old_node) != 0)
        return 2;
    if (ctx->repl_flags & CLUSTER_REPLACE_CANCEL) {
        if (ctx->npos != 2)
            return cl_usage();
        *req_len = cluster_node_replace_cancel_encode(old_node, req);
        return 0;
    }
    if (ctx->npos != 3)
        return cl_usage();
    if (num("NEW", ctx->pos[2], &new_node) != 0)
        return 2;
    if (old_node == new_node) {
        fprintf(stderr, "tsdb cluster node replace: OLD and NEW must be different nodes\n");
        return 2;
    }
    *req_len = cluster_node_replace_encode(old_node, new_node, req);
    return 0;
}

static int enc_volume_add(struct cl_ctx *ctx, uint8_t *req, size_t cap, size_t *req_len)
{
    ctx->peer = ctx->pos[0];
    const char *vname = ctx->pos[1];
    size_t n = strlen(vname);
    if (n == 0 || n >= META_NAME_MAX) {
        fprintf(stderr, "tsdb cluster: %s: a volume name is 1 to %d bytes\n", vname, META_NAME_MAX - 1);
        return 2;
    }
    if (ctx->sh_path) {
        if (ctx->ec_k) {
            fprintf(stderr, "tsdb cluster volume add: --shared cannot be combined with --redundancy ec=...\n");
            return 2;
        }
        if (ctx->sh_path[0] != '/') {
            fprintf(stderr, "tsdb cluster volume add: --shared path must be absolute\n");
            return 2;
        }
        ctx->op = CLUSTER_OP_VOLUME_ADD_SHARED;
        *req_len = cluster_volume_add_shared_encode(vname, ctx->replicas, ctx->sh_path, ctx->sh_export, ctx->sh_fstype,
                                                    ctx->sh_group, req, cap);
        if (*req_len == 0) {
            fprintf(stderr, "tsdb cluster volume add: shared storage parameters too long\n");
            return 2;
        }
        return 0;
    }
    ctx->op = ctx->ec_k ? CLUSTER_OP_VOLUME_ADD_EC : CLUSTER_OP_VOLUME_ADD;
    *req_len = ctx->ec_k ? cluster_volume_add_ec_encode(vname, ctx->replicas, (uint8_t)ctx->ec_k, (uint8_t)ctx->ec_m, req)
                         : cluster_volume_add_encode(vname, ctx->replicas, req);
    return 0;
}

/* Resolve VOLUME by exact name in PEER's status, else numeric volume number. */
static int resolve_volume_arg(const char *cmd, const char *s, const char *addr, const uint8_t *secret, size_t slen,
                              uint32_t *out)
{
    char *end;
    unsigned long v = strtoul(s, &end, 10);
    int numeric = *s && isdigit((unsigned char)*s) && !*end && v > 0 && v <= UINT32_MAX;
    char err[1024];
    int rc;
    uint8_t *reply = NULL;
    size_t len = 0;
    int adm_rc = cluster_admin(addr, secret, slen, CLUSTER_OP_STATUS, NULL, 0, 30000, &rc, &reply, &len, err, sizeof err);
    if (adm_rc != 0) {
        fprintf(stderr, "tsdb cluster: %s\n", err);
        if (adm_rc == -2)
            exit(2);
        return -1;
    }
    struct cluster_status st;
    struct meta_state m;
    meta_init(&m);
    int found = 0;
    if (rc == 0 && cluster_status_parse(reply, len, &st) == 0) {
        if (st.image_len && meta_snapshot_decode(&m, st.image, st.image_len) == META_OK)
            for (uint32_t i = 0; i < m.nvolumes; i++)
                if (!strcmp(m.volumes[i].name, s)) {
                    *out = m.volumes[i].number;
                    found = 1;
                }
        cluster_status_free(&st);
    }
    meta_free(&m);
    free(reply);
    if (!found && numeric) {
        *out = (uint32_t)v;
        found = 1;
    }
    if (!found)
        fprintf(stderr, "tsdb cluster %s: no volume named %s in the status of %s\n", cmd, s, addr);
    return found ? 0 : -1;
}

static int enc_volume_gc_resume(struct cl_ctx *ctx, uint8_t *req, size_t cap, size_t *req_len)
{
    (void)cap;
    ctx->peer = ctx->pos[0];
    uint32_t gv = 0;
    if (resolve_volume_arg("volume gc resume", ctx->pos[1], ctx->peer, ctx->secret, ctx->slen, &gv) != 0)
        return 1;
    for (int j = 0; j < 4; j++)
        req[j] = (uint8_t)(gv >> (8 * j));
    *req_len = 4;
    return 0;
}

static int enc_volume_redundancy(struct cl_ctx *ctx, uint8_t *req, size_t cap, size_t *req_len)
{
    if (cap < 16)
        return 1;
    ctx->peer = ctx->pos[0];
    struct meta_redundancy_target tgt;
    memset(&tgt, 0, sizeof tgt);
    if (ctx->red_flags & CLUSTER_REDUND_CANCEL) {
        if (ctx->npos != 2) {
            fprintf(stderr, "tsdb cluster volume redundancy: --cancel takes no target geometry\n");
            return 2;
        }
    } else {
        if (ctx->npos != 3) {
            fprintf(stderr, "tsdb cluster volume redundancy: expected target ec=K+M or replicas=N (or --cancel)\n");
            return 2;
        }
        const char *rv = ctx->pos[2];
        char *end = NULL;
        if (!strncmp(rv, "replicas=", 9)) {
            uint32_t nr = 0;
            if (num("replicas=", rv + 9, &nr) != 0 || nr > META_REPLICAS_MAX) {
                fprintf(stderr, "tsdb cluster volume redundancy: %s: expected replicas=1..%d\n", rv, META_REPLICAS_MAX);
                return 2;
            }
            tgt.redundancy = META_RED_REPLICAS;
            tgt.replicas = nr;
        } else if (!strncmp(rv, "ec=", 3)) {
            unsigned long k = strtoul(rv + 3, &end, 10), m = 0;
            int ok = end != rv + 3 && *end == '+' && isdigit((unsigned char)rv[3]);
            if (ok) {
                const char *ms = end + 1;
                m = strtoul(ms, &end, 10);
                ok = end != ms && !*end && isdigit((unsigned char)ms[0]);
            }
            if (!ok || k < 1 || k > META_EC_K_MAX || m < 1 || m > META_EC_M_MAX) {
                fprintf(stderr, "tsdb cluster volume redundancy: %s: expected ec=K+M with K 1 to %d and M 1 to %d\n",
                        rv, META_EC_K_MAX, META_EC_M_MAX);
                return 2;
            }
            tgt.redundancy = META_RED_EC;
            tgt.ec_k = (uint8_t)k;
            tgt.ec_m = (uint8_t)m;
            tgt.replicas = (uint32_t)(m + 1);
        } else {
            fprintf(stderr, "tsdb cluster volume redundancy: %s: expected ec=K+M or replicas=N\n", rv);
            return 2;
        }
    }
    uint32_t vol = 0;
    if (resolve_volume_arg("volume redundancy", ctx->pos[1], ctx->peer, ctx->secret, ctx->slen, &vol) != 0)
        return 1;
    *req_len = cluster_volume_redundancy_encode(vol, &tgt, ctx->red_flags, req);
    return 0;
}

static int parse_store_hex(const char *s, uint8_t out[16]);

static int parse_flag_volume_salvage(struct cl_ctx *ctx, int argc, char **argv, int *idx)
{
    int i = *idx;
    if (strcmp(argv[i], "--force") == 0) {
        ctx->salvage_flags |= CLUSTER_SALVAGE_FORCE;
        return 1;
    }
    if (strcmp(argv[i], "--from-backup") == 0) {
        if (i + 1 >= argc) {
            fprintf(stderr, "tsdb cluster volume salvage: --from-backup requires a directory path\n");
            return -1;
        }
        const char *d = argv[++i];
        if (!d[0] || strlen(d) >= META_BACKUP_DIR_MAX) {
            fprintf(stderr, "tsdb cluster volume salvage: invalid --from-backup path\n");
            return -1;
        }
        snprintf(ctx->salvage_dir, sizeof ctx->salvage_dir, "%s", d);
        ctx->salvage_flags |= CLUSTER_SALVAGE_FROM_BACKUP;
        *idx = i;
        return 1;
    }
    if (strcmp(argv[i], "--cluster-uuid") == 0) {
        if (i + 1 >= argc) {
            fprintf(stderr, "tsdb cluster volume salvage: --cluster-uuid requires 32 hex chars\n");
            return -1;
        }
        if (parse_store_hex(argv[++i], ctx->salvage_uuid) != 0)
            return -1;
        ctx->salvage_has_uuid = 1;
        *idx = i;
        return 1;
    }
    return 0;
}

static int enc_volume_salvage(struct cl_ctx *ctx, uint8_t *req, size_t cap, size_t *req_len)
{
    if (ctx->salvage_has_uuid && !(ctx->salvage_flags & CLUSTER_SALVAGE_FROM_BACKUP)) {
        fprintf(stderr, "tsdb cluster volume salvage: --cluster-uuid requires --from-backup DIR\n");
        return 2;
    }
    ctx->peer = ctx->pos[0];
    uint32_t sv = 0;
    if (resolve_volume_arg("volume salvage", ctx->pos[1], ctx->peer, ctx->secret, ctx->slen, &sv) != 0)
        return 1;
    struct cluster_salvage_req sreq;
    memset(&sreq, 0, sizeof sreq);
    sreq.volume = sv;
    sreq.flags = ctx->salvage_flags;
    if (ctx->salvage_flags & CLUSTER_SALVAGE_FROM_BACKUP) {
        snprintf(sreq.backup_dir, sizeof sreq.backup_dir, "%s", ctx->salvage_dir);
        sreq.has_uuid = ctx->salvage_has_uuid;
        if (sreq.has_uuid)
            memcpy(sreq.cluster_uuid, ctx->salvage_uuid, 16);
    }
    size_t n = cluster_volume_salvage_encode_ex(&sreq, req, cap);
    if (n == 0) {
        fprintf(stderr, "tsdb cluster volume salvage: invalid --from-backup path\n");
        return 2;
    }
    *req_len = n;
    return 0;
}

static int enc_vol_node(struct cl_ctx *ctx, uint8_t *req, size_t cap, size_t *req_len)
{
    (void)cap;
    ctx->peer = ctx->pos[0];
    uint32_t vol = 0, node = 0;
    if (ctx->op == CLUSTER_OP_VOLUME_FORCE) {
        char *end1, *end2;
        unsigned long fv = strtoul(ctx->pos[1], &end1, 10), fn = strtoul(ctx->pos[2], &end2, 10);
        if (!isdigit((unsigned char)ctx->pos[1][0]) || !isdigit((unsigned char)ctx->pos[2][0]) || *end1 || *end2 ||
            !fv || !fn || fv > UINT32_MAX || fn > UINT32_MAX)
            return cl_usage();
        vol = (uint32_t)fv;
        node = (uint32_t)fn;
    } else {
        if (num("VOLUME", ctx->pos[1], &vol) != 0 || num("NODE", ctx->pos[2], &node) != 0)
            return 2;
    }
    *req_len = cluster_volume_force_encode(vol, node, req);
    return 0;
}

static int enc_volume_move(struct cl_ctx *ctx, uint8_t *req, size_t cap, size_t *req_len)
{
    ctx->peer = ctx->pos[0];
    uint32_t vol = 0;
    if (num("VOLUME", ctx->pos[1], &vol) != 0)
        return 2;
    /* SHOULD-FIX 4: allow both `volume move PEER VOL NODE [--dead OLD]` AND `volume move PEER VOL --to NODE`
     * (without --log/--from/--pos) for shared-mode planned/attested moves. */
    if (ctx->mv_dead ||
        ((ctx->npos == 3 || ctx->mv_to) && !ctx->have_pos && !ctx->mv_flags && !ctx->mv_from)) {
        uint32_t target = ctx->mv_to;
        if (!target && ctx->npos == 3 && num("NODE", ctx->pos[2], &target) != 0)
            return 2;
        if (!target) {
            fprintf(stderr, "tsdb cluster volume move: target NODE is required\n");
            return 2;
        }
        ctx->op = CLUSTER_OP_VOLUME_MOVE_SHARED;
        *req_len = cluster_volume_move_shared_encode(vol, target, ctx->mv_dead, ctx->mv_who, req, cap);
        if (*req_len == 0)
            return 2;
        return 0;
    }
    if (ctx->have_pos) {
        if (ctx->mv_flags || ctx->mv_from || !ctx->mv_to) {
            fprintf(stderr, "tsdb cluster volume move --pos: --pos P and --to NODE are required (no --log/--from)\n");
            return 2;
        }
        ctx->op = CLUSTER_OP_VOLUME_MOVE_POS;
        *req_len = cluster_volume_move_pos_encode(vol, ctx->mv_pos, ctx->mv_to, req);
        return 0;
    }
    if (!(ctx->mv_flags & CLUSTER_MOVE_LOG) || !ctx->mv_from || !ctx->mv_to || ctx->mv_from == ctx->mv_to) {
        fprintf(stderr, "tsdb cluster volume move: --log, --from NODE and --to NODE (another node) are required\n");
        return 2;
    }
    if ((ctx->mv_flags & CLUSTER_MOVE_FORCE) && !(ctx->mv_flags & CLUSTER_MOVE_CANCEL)) {
        fprintf(stderr, "tsdb cluster volume move: --force goes with --cancel\n");
        return 2;
    }
    *req_len = cluster_volume_move_encode(vol, ctx->mv_from, ctx->mv_to, ctx->mv_flags, req);
    return 0;
}

static int enc_domain_maint(struct cl_ctx *ctx, uint8_t *req, size_t cap, size_t *req_len)
{
    ctx->peer = ctx->pos[0];
    const char *dom = ctx->pos[1];
    const char *mode = ctx->pos[2];
    uint8_t st;
    if (!strcmp(mode, "on"))
        st = META_DOM_MAINTENANCE;
    else if (!strcmp(mode, "off"))
        st = META_DOM_NORMAL;
    else {
        fprintf(stderr, "tsdb cluster domain maint: expected 'on' or 'off', got '%s'\n", mode);
        return 2;
    }
    *req_len = cluster_domain_state_encode(dom, st, req, cap);
    return *req_len ? 0 : 2;
}

static int enc_domain_rolled_back(struct cl_ctx *ctx, uint8_t *req, size_t cap, size_t *req_len)
{
    ctx->peer = ctx->pos[0];
    *req_len = cluster_domain_state_encode(ctx->pos[1], META_DOM_ROLLED_BACK, req, cap);
    return *req_len ? 0 : 2;
}

static int enc_volume_relocate(struct cl_ctx *ctx, uint8_t *req, size_t cap, size_t *req_len)
{
    ctx->peer = ctx->pos[0];
    uint32_t vol = 0;
    if (num("VOLUME", ctx->pos[1], &vol) != 0)
        return 2;
    *req_len = cluster_volume_relocate_encode(vol, ctx->pos[2], req, cap);
    return *req_len ? 0 : 2;
}

static int enc_volume_ack_div(struct cl_ctx *ctx, uint8_t *req, size_t cap, size_t *req_len)
{
    (void)cap;
    ctx->peer = ctx->pos[0];
    uint32_t vol = 0;
    if (num("VOLUME", ctx->pos[1], &vol) != 0)
        return 2;
    *req_len = cluster_volume_ack_div_encode(vol, req);
    return 0;
}

static int enc_adopt(struct cl_ctx *ctx, uint8_t *req, size_t cap, size_t *req_len)
{
    (void)req;
    (void)cap;
    (void)req_len;
    const char *peer = ctx->pos[0];
    const char *root = ctx->pos[1];
    char vfile[4096];
    snprintf(vfile, sizeof vfile, "%s/VOLUMES", root);
    FILE *f = fopen(vfile, "r");
    if (!f) {
        fprintf(stderr, "tsdb cluster adopt: cannot open %s: %s\n", vfile, strerror(errno));
        return 1;
    }
    char sfile[4096];
    snprintf(sfile, sizeof sfile, "%s/SERIES", root);
    struct stat sst;
    if (stat(sfile, &sst) == 0 && sst.st_size > 0) {
        fprintf(stderr, "tsdb cluster adopt: %s holds root series; migrate volume 0 first before adopting\n", root);
        fclose(f);
        return 1;
    }
    char line[4096];
    int adopted = 0;
    uint32_t line_idx = 0;
    while (fgets(line, sizeof line, f)) {
        size_t ll = strlen(line);
        while (ll && (line[ll - 1] == '\n' || line[ll - 1] == '\r'))
            line[--ll] = '\0';
        if (!ll)
            continue;
        /* MUST-FIX 6: real VOLUMES format is "%08x %s\n" (src/volumes.c:1030), space-delimited;
         * also tolerate tab-delimited lines. Volume 1 is the first entry in VOLUMES (volume 0 is root). */
        char *sep = strchr(line, ' ');
        if (!sep)
            sep = strchr(line, '\t');
        if (!sep || sep[1] != '/')
            continue;
        line_idx++;
        const char *vpath = sep + 1;
        /* Read volume=N from <vpath>/META if present so series IDs stay valid; fallback to line_idx. */
        uint32_t want_num = line_idx;
        char mpath[4096];
        snprintf(mpath, sizeof mpath, "%s/META", vpath);
        FILE *mf = fopen(mpath, "r");
        if (mf) {
            char ml[256];
            while (fgets(ml, sizeof ml, mf)) {
                if (strncmp(ml, "volume=", 7) == 0) {
                    unsigned long mv = strtoul(ml + 7, NULL, 10);
                    if (mv > 0 && mv <= META_VOLUME_MAX)
                        want_num = (uint32_t)mv;
                }
            }
            fclose(mf);
        }
        const char *base = strrchr(vpath, '/');
        const char *vname = (base && base[1]) ? base + 1 : "vol";
        char exp_buf[META_PATH_MAX];
        if (ctx->sh_export && ctx->sh_export[0])
            snprintf(exp_buf, sizeof exp_buf, "%s", ctx->sh_export);
        else
            snprintf(exp_buf, sizeof exp_buf, "adopted:%s", vpath);
        uint8_t body[2048];
        size_t blen = cluster_volume_add_shared_encode_num(vname, ctx->replicas, vpath, exp_buf,
                                                           ctx->sh_fstype ? ctx->sh_fstype : "nfs4",
                                                           ctx->sh_group ? ctx->sh_group : "", want_num, body,
                                                           sizeof body);
        if (!blen)
            continue;
        char err[512];
        int rc = 0;
        uint8_t *rep = NULL;
        size_t rlen = 0;
        char cur[META_ADDR_MAX + 1];
        snprintf(cur, sizeof cur, "%s", peer);
        for (int tries = 0; tries < 3; tries++) {
            int arc = cluster_admin(cur, ctx->secret, ctx->slen, CLUSTER_OP_VOLUME_ADD_SHARED, body, blen, 30000, &rc,
                                    &rep, &rlen, err, sizeof err);
            if (arc != 0) {
                fprintf(stderr, "tsdb cluster adopt: %s: %s\n", vpath, err);
                fclose(f);
                return 1;
            }
            if (rc == CLUSTER_ERR_NOTLEADER && rlen > 0 && rlen < sizeof cur) {
                memcpy(cur, rep, rlen);
                cur[rlen] = '\0';
                free(rep);
                rep = NULL;
                continue;
            }
            break;
        }
        if (rc != 0) {
            fprintf(stderr, "tsdb cluster adopt: %s: %s%s%.*s\n", vpath, cluster_strerror(rc), rlen ? ": " : "",
                    (int)rlen, rep ? (const char *)rep : "");
            free(rep);
            fclose(f);
            return 1;
        }
        uint32_t vnum = 0;
        if (rlen >= 4)
            vnum = (uint32_t)rep[0] | ((uint32_t)rep[1] << 8) | ((uint32_t)rep[2] << 16) | ((uint32_t)rep[3] << 24);
        free(rep);
        printf("adopted volume %u (%s) at %s\n", vnum, vname, vpath);
        adopted++;
    }
    fclose(f);
    if (adopted == 0)
        printf("no volumes listed in %s\n", vfile);
    return 0;
}

static int enc_status_summary(struct cl_ctx *ctx, uint8_t *req, size_t cap, size_t *req_len)
{
    (void)req;
    (void)cap;
    if (ctx->tree && ctx->json) {
        fprintf(stderr, "tsdb cluster status: cannot combine --tree with --json\n");
        return 2;
    }
    ctx->status_view = CL_VIEW_SUMMARY;
    ctx->peer = ctx->pos[0];
    *req_len = 0;
    return 0;
}

static int enc_list(struct cl_ctx *ctx, uint8_t *req, size_t cap, size_t *req_len)
{
    (void)req;
    (void)cap;
    if (ctx->script_mode && ctx->json) {
        fprintf(stderr, "tsdb cluster list: cannot combine -H with --json\n");
        return 2;
    }
    ctx->peer = ctx->pos[0];
    *req_len = 0;
    return 0;
}

static int enc_get(struct cl_ctx *ctx, uint8_t *req, size_t cap, size_t *req_len)
{
    (void)req;
    (void)cap;
    if (ctx->script_mode && ctx->json) {
        fprintf(stderr, "tsdb cluster get: cannot combine -H with --json\n");
        return 2;
    }
    ctx->peer = ctx->pos[0];
    ctx->get_nkeys = 0;
    ctx->get_all = 0;
    if (ctx->npos == 1) {
        ctx->get_all = 1;
    } else {
        for (int a = 1; a < ctx->npos; a++) {
            const char *p = ctx->pos[a];
            while (*p) {
                const char *comma = strchr(p, ',');
                size_t klen = comma ? (size_t)(comma - p) : strlen(p);
                if (klen == 0 || klen >= 64) {
                    fprintf(stderr, "tsdb cluster get: invalid property name in '%s'\n", ctx->pos[a]);
                    return 2;
                }
                char key[64];
                memcpy(key, p, klen);
                key[klen] = '\0';
                if (!strcmp(key, "all")) {
                    ctx->get_all = 1;
                } else {
                    int idx = meta_settings_find(key);
                    if (idx < 0) {
                        fprintf(stderr, "tsdb cluster get: unknown property '%s'\n", key);
                        return 2;
                    }
                    if (ctx->get_nkeys >= (int)(sizeof ctx->get_keys / sizeof ctx->get_keys[0])) {
                        fprintf(stderr, "tsdb cluster get: too many properties\n");
                        return 2;
                    }
                    ctx->get_keys[ctx->get_nkeys++] = (size_t)idx;
                }
                p = comma ? comma + 1 : p + klen;
            }
        }
        if (!ctx->get_all && ctx->get_nkeys == 0)
            ctx->get_all = 1;
    }
    *req_len = 0;
    return 0;
}

static int enc_status_volumes(struct cl_ctx *ctx, uint8_t *req, size_t cap, size_t *req_len)
{
    (void)req;
    (void)cap;
    ctx->status_view = CL_VIEW_VOLUMES;
    ctx->peer = ctx->pos[0];
    *req_len = 0;
    return 0;
}

static int enc_status_volume(struct cl_ctx *ctx, uint8_t *req, size_t cap, size_t *req_len)
{
    (void)req;
    (void)cap;
    ctx->status_view = CL_VIEW_VOLUME;
    ctx->vol_arg = ctx->pos[0];
    ctx->peer = ctx->pos[1];
    *req_len = 0;
    return 0;
}

static int enc_status_disks(struct cl_ctx *ctx, uint8_t *req, size_t cap, size_t *req_len)
{
    (void)req;
    (void)cap;
    ctx->status_view = CL_VIEW_DISKS;
    ctx->peer = ctx->pos[0];
    *req_len = 0;
    return 0;
}

static int enc_settings_show(struct cl_ctx *ctx, uint8_t *req, size_t cap, size_t *req_len)
{
    (void)req;
    (void)cap;
    ctx->peer = ctx->pos[0];
    *req_len = 0;
    return 0;
}

static int parse_setting_kv(const char *arg, size_t *idx_out, uint32_t *val_out)
{
    const char *eq = strchr(arg, '=');
    if (!eq || eq == arg || !eq[1]) {
        fprintf(stderr, "tsdb cluster settings set: '%s': expected KEY=VALUE\n", arg);
        return -1;
    }
    char key[64];
    size_t klen = (size_t)(eq - arg);
    if (klen >= sizeof key) {
        fprintf(stderr, "tsdb cluster settings set: unknown setting '%.*s'\n", (int)klen, arg);
        return -1;
    }
    memcpy(key, arg, klen);
    key[klen] = '\0';
    int idx = meta_settings_find(key);
    if (idx < 0) {
        fprintf(stderr, "tsdb cluster settings set: unknown setting '%s'\n", key);
        return -1;
    }
    const struct meta_setting_info *in = meta_settings_info((size_t)idx);
    const char *vs = eq + 1;
    if (in->type == META_SET_BOOL) {
        if (!strcmp(vs, "on") || !strcmp(vs, "1") || !strcmp(vs, "true"))
            *val_out = 1;
        else if (!strcmp(vs, "off") || !strcmp(vs, "0") || !strcmp(vs, "false"))
            *val_out = 0;
        else {
            fprintf(stderr, "tsdb cluster settings set: %s=%s: expected on|off (or 1|0)\n", key, vs);
            return -1;
        }
    } else if (in->type == META_SET_FAILOVER) {
        if (!strcmp(vs, "lease"))
            *val_out = META_FAILOVER_LEASE;
        else if (!strcmp(vs, "attested"))
            *val_out = META_FAILOVER_ATTESTED;
        else if (!strcmp(vs, "bmc"))
            *val_out = META_FAILOVER_BMC;
        else {
            fprintf(stderr, "tsdb cluster settings set: %s=%s: expected lease|attested|bmc\n", key, vs);
            return -1;
        }
    } else {
        char *end = NULL;
        errno = 0;
        unsigned long v = strtoul(vs, &end, 10);
        if (!vs[0] || !isdigit((unsigned char)vs[0]) || *end || errno == ERANGE || v > UINT32_MAX) {
            fprintf(stderr, "tsdb cluster settings set: %s=%s: expected a non-negative integer\n", key, vs);
            return -1;
        }
        *val_out = (uint32_t)v;
    }
    *idx_out = (size_t)idx;
    return 0;
}

static int fetch_meta_state(const char *addr, const uint8_t *secret, size_t slen, struct meta_state *m_out,
                            uint32_t *self_out, uint32_t *leader_out, char *err, size_t errn)
{
    int rc = 0;
    uint8_t *reply = NULL;
    size_t len = 0;
    int adm_rc = cluster_admin(addr, secret, slen, CLUSTER_OP_STATUS, NULL, 0, 30000, &rc, &reply, &len, err, errn);
    if (adm_rc != 0) {
        if (adm_rc == -2) {
            fprintf(stderr, "tsdb cluster: %s\n", err);
            exit(2);
        }
        return -1;
    }
    if (rc != 0) {
        snprintf(err, errn, "status: %s", cluster_strerror(rc));
        free(reply);
        return -1;
    }
    struct cluster_status st;
    if (cluster_status_parse(reply, len, &st) != 0) {
        snprintf(err, errn, "status reply does not decode");
        free(reply);
        return -1;
    }
    int ok = st.image_len && meta_snapshot_decode(m_out, st.image, st.image_len) == META_OK;
    if (self_out)
        *self_out = st.self;
    if (leader_out)
        *leader_out = st.leader;
    cluster_status_free(&st);
    free(reply);
    if (!ok || !m_out->initialised) {
        snprintf(err, errn, "cluster is not initialised");
        return -1;
    }
    return 0;
}

static int enc_settings_set(struct cl_ctx *ctx, uint8_t *req, size_t cap, size_t *req_len)
{
    size_t idxs[48];
    uint32_t vals[48];
    int nk = ctx->npos - 1;
    if (nk < 1 || nk > 47)
        return cl_usage();
    for (int i = 0; i < nk; i++) {
        if (parse_setting_kv(ctx->pos[1 + i], &idxs[i], &vals[i]) != 0)
            return 2;
    }
    if (cap < 8 + 4 * META_SETTINGS_WORDS) {
        fprintf(stderr, "tsdb cluster settings set: internal buffer too small\n");
        return 1;
    }
    ctx->peer = ctx->pos[0];
    struct meta_state m;
    meta_init(&m);
    uint32_t self_id = 0, leader_id = 0;
    char err[1024];
    if (fetch_meta_state(ctx->peer, ctx->secret, ctx->slen, &m, &self_id, &leader_id, err, sizeof err) != 0) {
        fprintf(stderr, "tsdb cluster settings set: %s\n", err);
        meta_free(&m);
        return 1;
    }
    /* When talking to a follower that knows the leader, read the leader's current settings_version directly so an
     * operator pointing at a follower does not get spurious STALE from follower replication lag. */
    if (leader_id && leader_id != self_id) {
        const struct meta_member *lm = meta_member(&m, leader_id);
        if (lm && lm->peer[0]) {
            snprintf(ctx->resolved_peer, sizeof ctx->resolved_peer, "%s", lm->peer);
            struct meta_state ml;
            meta_init(&ml);
            if (fetch_meta_state(ctx->resolved_peer, ctx->secret, ctx->slen, &ml, NULL, NULL, err, sizeof err) == 0) {
                meta_free(&m);
                m = ml;
                ctx->peer = ctx->resolved_peer;
            } else {
                meta_free(&ml);
            }
        }
    }
    if (ctx->have_set_ver && ctx->set_ver != m.settings_version) {
        fprintf(stderr,
                "tsdb cluster settings set: STALE: expected settings version %" PRIu64
                ", cluster is at version %" PRIu64 "; retry\n",
                ctx->set_ver, m.settings_version);
        meta_free(&m);
        return 1;
    }
    struct meta_settings s = m.set;
    uint64_t ver = m.settings_version;
    for (int i = 0; i < nk; i++)
        meta_settings_set(&s, idxs[i], vals[i]);
    *req_len = cluster_settings_set_encode(ver, &s, req);
    meta_free(&m);
    return 0;
}

/* ---- reply printers ---- */

static int prt_init(struct cl_ctx *ctx, const uint8_t *reply, size_t len)
{
    (void)reply;
    (void)len;
    printf("initialised: node 1 at %s\n", ctx->target);
    if (ctx->superuser) {
        if (cluster_user_add_first(ctx->target, ctx->secret, ctx->slen, ctx->superuser, ctx->pwfile) == 0)
            return 0;
        fprintf(stderr, "tsdb cluster init: the cluster is initialised without its superuser; make it with "
                        "tsdb cluster user add %s %s --superuser --password-file F --secret-file F\n",
                ctx->target, ctx->superuser);
        return 1;
    }
    return 0;
}

static int prt_node_add(struct cl_ctx *ctx, const uint8_t *reply, size_t len)
{
    (void)reply;
    (void)len;
    printf("added %s\n", ctx->pos[1]);
    return 0;
}

static int prt_text_reply(struct cl_ctx *ctx, const uint8_t *reply, size_t len)
{
    (void)ctx;
    printf("%.*s\n", (int)len, (const char *)reply);
    return 0;
}

static int prt_volume_add(struct cl_ctx *ctx, const uint8_t *reply, size_t len)
{
    uint32_t number = 0;
    for (size_t k = 0; k < 4 && k < len; k++)
        number |= (uint32_t)reply[k] << (8 * k);
    printf("added volume %s: number %" PRIu32 "\n", ctx->pos[1], number);
    return 0;
}

static int prt_volume_gc_resume(struct cl_ctx *ctx, const uint8_t *reply, size_t len)
{
    (void)reply;
    (void)len;
    printf("volume %s: orphan collection resumed\n", ctx->pos[1]);
    return 0;
}

static int prt_status(struct cl_ctx *ctx, const uint8_t *reply, size_t len)
{
    struct cluster_status st;
    if (cluster_status_parse(reply, len, &st) != 0) {
        fprintf(stderr, "tsdb cluster status: the reply does not decode\n");
        return 1;
    }
    int rc = 0;
    switch (ctx->status_view) {
    case CL_VIEW_SUMMARY:
        if (ctx->json)
            print_status_summary_json(&st);
        else if (ctx->tree)
            print_status_tree(&st);
        else
            print_status_summary_text(&st);
        break;
    case CL_VIEW_VOLUMES:
        rc = print_status_volumes(&st, ctx->json);
        break;
    case CL_VIEW_VOLUME:
        rc = print_status_volume(&st, ctx->vol_arg, ctx->json);
        break;
    case CL_VIEW_DISKS:
        rc = print_status_disks(&st, ctx->json);
        break;
    default:
        rc = 1;
        break;
    }
    cluster_status_free(&st);
    return rc;
}

static int prt_list(struct cl_ctx *ctx, const uint8_t *reply, size_t len)
{
    struct cluster_status st;
    if (cluster_status_parse(reply, len, &st) != 0) {
        fprintf(stderr, "tsdb cluster list: the reply does not decode\n");
        return 1;
    }
    int rc = print_cluster_list(&st, ctx->script_mode, ctx->json);
    cluster_status_free(&st);
    return rc;
}

static void fmt_setting_value(const struct meta_settings *s, size_t idx, char *buf, size_t cap)
{
    const struct meta_setting_info *in = meta_settings_info(idx);
    uint32_t v = meta_settings_get(s, idx);
    if (in->type == META_SET_BOOL)
        snprintf(buf, cap, "%s", v ? "on" : "off");
    else if (in->type == META_SET_FAILOVER)
        snprintf(buf, cap, "%s",
                 v == META_FAILOVER_BMC ? "bmc" : v == META_FAILOVER_ATTESTED ? "attested" : "lease");
    else
        snprintf(buf, cap, "%" PRIu32, v);
}

static int prt_get(struct cl_ctx *ctx, const uint8_t *reply, size_t len)
{
    struct cluster_status st;
    if (cluster_status_parse(reply, len, &st) != 0) {
        fprintf(stderr, "tsdb cluster get: the reply does not decode\n");
        return 1;
    }
    struct meta_state m;
    meta_init(&m);
    int ok = st.image_len && meta_snapshot_decode(&m, st.image, st.image_len) == META_OK;
    cluster_status_free(&st);
    if (!ok || !m.initialised) {
        fprintf(stderr, "tsdb cluster get: cluster is not initialised\n");
        meta_free(&m);
        return 1;
    }

    size_t nset = meta_settings_count();
    size_t list_buf[64];
    size_t nlist = 0;
    if (ctx->get_all) {
        for (size_t i = 0; i < nset && nlist < sizeof list_buf / sizeof list_buf[0]; i++)
            list_buf[nlist++] = i;
    } else {
        for (int i = 0; i < ctx->get_nkeys && nlist < sizeof list_buf / sizeof list_buf[0]; i++)
            list_buf[nlist++] = ctx->get_keys[i];
    }

    if (ctx->json) {
        char u[33];
        hex16(m.uuid, u);
        fputs("{\n", stdout);
        fputs("  \"view\": \"get\",\n", stdout);
        printf("  \"cluster_uuid\": \"%s\",\n", u);
        printf("  \"settings_version\": %" PRIu64 ",\n", m.settings_version);
        fputs("  \"properties\": {\n", stdout);
        for (size_t i = 0; i < nlist; i++) {
            size_t idx = list_buf[i];
            const struct meta_setting_info *in = meta_settings_info(idx);
            uint32_t v = meta_settings_get(&m.set, idx);
            printf("    \"%s\": {\"value\": ", in->name);
            if (in->type == META_SET_BOOL)
                fputs(v ? "true" : "false", stdout);
            else if (in->type == META_SET_FAILOVER)
                printf("\"%s\"",
                       v == META_FAILOVER_BMC ? "bmc" : v == META_FAILOVER_ATTESTED ? "attested" : "lease");
            else
                printf("%" PRIu32, v);
            printf(", \"source\": \"%s\"}%s\n", in->live ? "live" : "init-only", i + 1 < nlist ? "," : "");
        }
        fputs("  }\n}\n", stdout);
    } else {
        if (!ctx->script_mode)
            printf("%-22s %-12s %s\n", "PROPERTY", "VALUE", "SOURCE");
        for (size_t i = 0; i < nlist; i++) {
            size_t idx = list_buf[i];
            const struct meta_setting_info *in = meta_settings_info(idx);
            char val[32];
            fmt_setting_value(&m.set, idx, val, sizeof val);
            if (ctx->script_mode)
                printf("%s\t%s\t%s\n", in->name, val, in->live ? "live" : "init-only");
            else
                printf("%-22s %-12s %s\n", in->name, val, in->live ? "live" : "init-only");
        }
    }
    meta_free(&m);
    return 0;
}

static int prt_settings_show(struct cl_ctx *ctx, const uint8_t *reply, size_t len)
{
    struct cluster_status st;
    if (cluster_status_parse(reply, len, &st) != 0) {
        fprintf(stderr, "tsdb cluster settings show: the reply does not decode\n");
        return 1;
    }
    struct meta_state m;
    meta_init(&m);
    int ok = st.image_len && meta_snapshot_decode(&m, st.image, st.image_len) == META_OK;
    cluster_status_free(&st);
    if (!ok || !m.initialised) {
        fprintf(stderr, "tsdb cluster settings show: cluster is not initialised\n");
        meta_free(&m);
        return 1;
    }
    size_t nset = meta_settings_count();
    if (ctx->json) {
        char u[33];
        hex16(m.uuid, u);
        fputs("{\n", stdout);
        fputs("  \"view\": \"settings\",\n", stdout);
        printf("  \"cluster_uuid\": \"%s\",\n", u);
        printf("  \"settings_version\": %" PRIu64 ",\n", m.settings_version);
        fputs("  \"settings\": {\n", stdout);
        for (size_t i = 0; i < nset; i++) {
            const struct meta_setting_info *in = meta_settings_info(i);
            uint32_t v = meta_settings_get(&m.set, i);
            printf("    \"%s\": ", in->name);
            if (in->type == META_SET_BOOL)
                fputs(v ? "true" : "false", stdout);
            else if (in->type == META_SET_FAILOVER)
                printf("\"%s\"", v == META_FAILOVER_BMC ? "bmc" : v == META_FAILOVER_ATTESTED ? "attested" : "lease");
            else
                printf("%" PRIu32, v);
            printf("%s\n", i + 1 < nset ? "," : "");
        }
        fputs("  },\n", stdout);
        fputs("  \"live_keys\": [", stdout);
        int first = 1;
        for (size_t i = 0; i < nset; i++) {
            const struct meta_setting_info *in = meta_settings_info(i);
            if (!in->live)
                continue;
            printf("%s\"%s\"", first ? "" : ", ", in->name);
            first = 0;
        }
        fputs("],\n", stdout);
        fputs("  \"init_only_keys\": [", stdout);
        first = 1;
        for (size_t i = 0; i < nset; i++) {
            const struct meta_setting_info *in = meta_settings_info(i);
            if (in->live)
                continue;
            printf("%s\"%s\"", first ? "" : ", ", in->name);
            first = 0;
        }
        fputs("]\n", stdout);
        fputs("}\n", stdout);
    } else {
        printf("settings_version %" PRIu64 "\n", m.settings_version);
        for (size_t i = 0; i < nset; i++) {
            const struct meta_setting_info *in = meta_settings_info(i);
            uint32_t v = meta_settings_get(&m.set, i);
            if (in->type == META_SET_BOOL)
                printf("%-22s %-10s %s\n", in->name, v ? "on" : "off", in->live ? "live" : "init-only");
            else if (in->type == META_SET_FAILOVER)
                printf("%-22s %-10s %s\n", in->name,
                       v == META_FAILOVER_BMC ? "bmc" : v == META_FAILOVER_ATTESTED ? "attested" : "lease",
                       in->live ? "live" : "init-only");
            else
                printf("%-22s %-10" PRIu32 " %s\n", in->name, v, in->live ? "live" : "init-only");
        }
    }
    meta_free(&m);
    return 0;
}

static const char help_balance[] =
    "usage: tsdb cluster balance PEER [--apply] --secret-file F\n"
    "\n"
    "  Inspect or apply the cluster balancer plan across log replicas, EC stripe positions, and leaders.\n"
    "  Without --apply, prints the dry-run plan size and whether it exceeds the 25% automatic cap.\n"
    "  With --apply, overrides the 25% automatic cap (and balance=off) and runs the plan at 5% concurrent bounds.\n"
    "  Refused while any rebuild is queued or active. Follows once to the Raft leader if PEER is a follower.\n";

static int parse_store_hex(const char *s, uint8_t out[16])
{
    if (!s || strlen(s) != 32) {
        fprintf(stderr, "tsdb cluster: STORE '%s' must be 32 hex characters\n", s ? s : "");
        return -1;
    }
    for (int i = 0; i < 16; i++) {
        unsigned v = 0;
        for (int k = 0; k < 2; k++) {
            char c = s[2 * i + k];
            unsigned d;
            if (c >= '0' && c <= '9')
                d = (unsigned)(c - '0');
            else if (c >= 'a' && c <= 'f')
                d = (unsigned)(c - 'a' + 10);
            else if (c >= 'A' && c <= 'F')
                d = (unsigned)(c - 'A' + 10);
            else {
                fprintf(stderr, "tsdb cluster: STORE '%s' must be 32 hex characters\n", s);
                return -1;
            }
            v = (v << 4) | d;
        }
        out[i] = (uint8_t)v;
    }
    return 0;
}

static int enc_disk_op(struct cl_ctx *ctx, uint8_t *req, size_t cap, size_t *req_len)
{
    if (cap < 20)
        return 1;
    ctx->peer = ctx->pos[0];
    uint32_t node = 0;
    uint8_t sid[16];
    if (num("NODE", ctx->pos[1], &node) != 0)
        return 2;
    if (parse_store_hex(ctx->pos[2], sid) != 0)
        return 2;
    *req_len = cluster_disk_op_encode(node, sid, req);
    return 0;
}

static int parse_flag_disk_replace(struct cl_ctx *ctx, int argc, char **argv, int *idx)
{
    (void)argc;
    if (strcmp(argv[*idx], "--force") == 0) {
        ctx->disk_replace_flags |= CLUSTER_DISK_REPLACE_FORCE;
        return 1;
    }
    return 0;
}

static int enc_disk_replace(struct cl_ctx *ctx, uint8_t *req, size_t cap, size_t *req_len)
{
    if (cap < 24)
        return 1;
    ctx->peer = ctx->pos[0];
    uint32_t node = 0;
    uint8_t sid[16];
    if (num("NODE", ctx->pos[1], &node) != 0)
        return 2;
    if (parse_store_hex(ctx->pos[2], sid) != 0)
        return 2;
    *req_len = cluster_disk_replace_encode(node, sid, ctx->disk_replace_flags, req);
    return 0;
}

static int enc_disk_class(struct cl_ctx *ctx, uint8_t *req, size_t cap, size_t *req_len)
{
    if (cap < 21)
        return 1;
    ctx->peer = ctx->pos[0];
    uint32_t node = 0;
    uint8_t sid[16];
    if (num("NODE", ctx->pos[1], &node) != 0)
        return 2;
    if (parse_store_hex(ctx->pos[2], sid) != 0)
        return 2;
    uint8_t cls = 0;
    if (strcmp(ctx->pos[3], "nvme") == 0)
        cls = META_DISK_NVME;
    else if (strcmp(ctx->pos[3], "ssd") == 0)
        cls = META_DISK_SSD;
    else if (strcmp(ctx->pos[3], "hdd") == 0)
        cls = META_DISK_HDD;
    else {
        fprintf(stderr, "tsdb cluster: CLASS '%s' must be nvme, ssd, or hdd\n", ctx->pos[3]);
        return 2;
    }
    *req_len = cluster_disk_class_encode(node, sid, cls, req);
    return 0;
}

static int enc_balance(struct cl_ctx *ctx, uint8_t *req, size_t cap, size_t *req_len)
{
    if (cap < 4)
        return 1;
    ctx->peer = ctx->pos[0];
    *req_len = cluster_balance_encode(ctx->bal_flags, req);
    return 0;
}

/* ---- upgrade check / status / finish (P1, E37, E38, §14.1) ---- */

static uint64_t cli_mono_ms(void)
{
    struct timespec ts;
    if (clock_gettime(CLOCK_MONOTONIC, &ts) != 0)
        return 0;
    return (uint64_t)ts.tv_sec * 1000ull + (uint64_t)ts.tv_nsec / 1000000ull;
}

static int run_compat_probe(const char *file, struct tsdb_compat_triple *triple, uint32_t *level, char *build,
                            size_t build_sz, char *err, size_t errn)
{
    if (!file || !file[0]) {
        snprintf(err, errn, "--to FILE is required");
        return -1;
    }
    if (access(file, X_OK) != 0) {
        snprintf(err, errn, "cannot execute %s: %s", file, strerror(errno));
        return -1;
    }
    int pfd[2];
    if (pipe(pfd) != 0) {
        snprintf(err, errn, "pipe: %s", strerror(errno));
        return -1;
    }
    (void)fcntl(pfd[0], F_SETFD, FD_CLOEXEC);
    (void)fcntl(pfd[1], F_SETFD, FD_CLOEXEC);
    int fl = fcntl(pfd[0], F_GETFL);
    if (fl >= 0)
        (void)fcntl(pfd[0], F_SETFL, fl | O_NONBLOCK);

    pid_t pid = fork();
    if (pid < 0) {
        snprintf(err, errn, "fork %s: %s", file, strerror(errno));
        close(pfd[0]);
        close(pfd[1]);
        return -1;
    }
    if (pid == 0) {
        close(pfd[0]);
        if (pfd[1] != STDOUT_FILENO) {
            if (dup2(pfd[1], STDOUT_FILENO) < 0)
                _exit(126);
            close(pfd[1]);
        } else {
            (void)fcntl(pfd[1], F_SETFD, 0);
        }
        int devnull = open("/dev/null", O_RDWR);
        if (devnull >= 0) {
            (void)dup2(devnull, STDIN_FILENO);
            (void)dup2(devnull, STDERR_FILENO);
            if (devnull > STDERR_FILENO)
                close(devnull);
        }
        char *av[] = {(char *)file, "--compat", NULL};
        execv(file, av);
        _exit(127);
    }

    close(pfd[1]);
    char buf[4096];
    size_t got = 0;
    uint64_t deadline = cli_mono_ms() + 5000ull;
    int timed_out = 0;
    int eof = 0;
    while (!eof) {
        uint64_t now = cli_mono_ms();
        if (now >= deadline) {
            timed_out = 1;
            break;
        }
        int rem = (int)(deadline - now);
        if (rem > 500)
            rem = 500;
        struct pollfd pf = {.fd = pfd[0], .events = POLLIN};
        int pr = poll(&pf, 1, rem);
        if (pr < 0) {
            if (errno == EINTR)
                continue;
            break;
        }
        if (pr == 0)
            continue;
        if (pf.revents & (POLLIN | POLLHUP | POLLERR)) {
            char chunk[512];
            ssize_t r = read(pfd[0], chunk, sizeof chunk);
            if (r > 0) {
                if (got < sizeof buf - 1) {
                    size_t take = (size_t)r;
                    if (take > sizeof buf - 1 - got)
                        take = sizeof buf - 1 - got;
                    memcpy(buf + got, chunk, take);
                    got += take;
                }
            } else if (r == 0) {
                eof = 1;
            } else if (errno != EAGAIN && errno != EWOULDBLOCK && errno != EINTR) {
                eof = 1;
            }
        }
    }
    close(pfd[0]);
    buf[got] = '\0';

    int st = 0;
    int reaped = 0;
    if (!timed_out) {
        for (;;) {
            pid_t wr = waitpid(pid, &st, WNOHANG);
            if (wr == pid) {
                reaped = 1;
                break;
            }
            if (wr < 0) {
                if (errno == EINTR)
                    continue;
                break;
            }
            if (cli_mono_ms() >= deadline) {
                timed_out = 1;
                break;
            }
            (void)poll(NULL, 0, 10);
        }
    }
    if (!reaped) {
        if (pid > 1)
            (void)kill(pid, SIGKILL);
        while (waitpid(pid, &st, 0) < 0 && errno == EINTR) {
        }
    }
    if (timed_out) {
        snprintf(err, errn, "%s --compat timed out after 5 s", file);
        return -1;
    }
    if (!WIFEXITED(st) || WEXITSTATUS(st) != 0) {
        if (WIFEXITED(st))
            snprintf(err, errn, "%s --compat exited with status %d", file, WEXITSTATUS(st));
        else if (WIFSIGNALED(st))
            snprintf(err, errn, "%s --compat killed by signal %d", file, WTERMSIG(st));
        else
            snprintf(err, errn, "%s --compat failed", file);
        return -1;
    }
    /* Parse the first line of output via tsdb_compat_parse(). */
    char *nl = strpbrk(buf, "\r\n");
    if (nl)
        *nl = '\0';
    if (tsdb_compat_parse(buf, triple, level, build, build_sz) != 0) {
        char safe[192];
        tsdb_compat_sanitize_log(buf, safe, sizeof safe);
        snprintf(err, errn, "%s --compat output is not a valid compat line: '%s'", file, safe);
        return -1;
    }
    return 0;
}

static int parse_flag_upgrade_check(struct cl_ctx *ctx, int argc, char **argv, int *idx)
{
    int i = *idx;
    if (!strcmp(argv[i], "--to")) {
        if (i + 1 >= argc)
            return cl_usage(), -1;
        ctx->upg_to = argv[++i];
        *idx = i;
        return 1;
    }
    return 0;
}

static int enc_upgrade_check(struct cl_ctx *ctx, uint8_t *req, size_t cap, size_t *req_len)
{
    (void)req;
    (void)cap;
    if (!ctx->upg_to || !ctx->upg_to[0]) {
        fprintf(stderr, "tsdb cluster upgrade check: --to FILE is required\n");
        return 2;
    }
    char err[512];
    if (run_compat_probe(ctx->upg_to, &ctx->upg_triple, &ctx->upg_level, ctx->upg_build, sizeof ctx->upg_build, err,
                         sizeof err) != 0) {
        fprintf(stderr, "tsdb cluster upgrade check: %s\n", err);
        return 1;
    }
    ctx->peer = ctx->pos[0];
    *req_len = 0;
    return 0;
}

static int check_compat_against_status(const struct cluster_upgrade_status *st, const struct tsdb_compat_triple *tt,
                                       uint32_t target_level, const char *target_build, int print_ok)
{
    struct tsdb_compat_triple ct = {st->cluster_triple[0], st->cluster_triple[1], st->cluster_triple[2]};
    /* The members run what they run: a window that was not closed by `upgrade finish` leaves the record behind, and a
     * build of the recorded triple is then refused at HELLO by the running peers. */
    for (uint32_t i = 0; i < st->nmembers; i++) {
        const struct cluster_upgrade_member *m = &st->members[i];
        if (m->state != META_UP || !m->have_build)
            continue;
        struct tsdb_compat_triple mt = {m->triple[0], m->triple[1], m->triple[2]};
        if (tsdb_compat_equal(&mt, &ct))
            continue;
        fprintf(stderr,
                "cluster compat: %" PRIu32 " %" PRIu32 " %" PRIu32 " (recorded)\n"
                "node %" PRIu32 " runs compat %" PRIu32 " %" PRIu32 " %" PRIu32 "\n"
                "a maintenance window was not finished: install the same build on every member, then run "
                "tsdb cluster upgrade finish\n",
                ct.disk, ct.meta, ct.peer, m->id, mt.disk, mt.meta, mt.peer);
        return 1;
    }
    if (tsdb_compat_equal(&ct, tt)) {
        if (target_level < st->cluster_version) {
            fprintf(stderr,
                    "cluster compat: %" PRIu32 " %" PRIu32 " %" PRIu32 " (cluster version %" PRIu32 ")\n"
                    "target  compat: %" PRIu32 " %" PRIu32 " %" PRIu32 " (level %" PRIu32 ", build %s)\n"
                    "target binary (level %" PRIu32 ") is older than the cluster's version %" PRIu32
                    " and cannot start (install a build that runs %" PRIu32 " or newer)\n",
                    ct.disk, ct.meta, ct.peer, st->cluster_version, tt->disk, tt->meta, tt->peer, target_level,
                    target_build && target_build[0] ? target_build : "?", target_level, st->cluster_version,
                    st->cluster_version);
            return 1;
        }
        if (print_ok) {
            printf("cluster compat: %" PRIu32 " %" PRIu32 " %" PRIu32 " (cluster version %" PRIu32 ")\n"
                   "target  compat: %" PRIu32 " %" PRIu32 " %" PRIu32 " (level %" PRIu32 ", build %s)\n"
                   "rolling upgrade possible\n",
                   ct.disk, ct.meta, ct.peer, st->cluster_version, tt->disk, tt->meta, tt->peer, target_level,
                   target_build && target_build[0] ? target_build : "?");
        }
        return 0;
    }
    char diffs[128] = {0};
    size_t doff = 0;
    if (ct.disk != tt->disk)
        doff += (size_t)snprintf(diffs + doff, sizeof diffs - doff, "%sdisk format", doff ? ", " : "");
    if (ct.meta != tt->meta)
        doff += (size_t)snprintf(diffs + doff, sizeof diffs - doff, "%smetadata version", doff ? ", " : "");
    if (ct.peer != tt->peer)
        doff += (size_t)snprintf(diffs + doff, sizeof diffs - doff, "%speer protocol", doff ? ", " : "");
    fprintf(stderr,
            "cluster compat: %" PRIu32 " %" PRIu32 " %" PRIu32 "\n"
            "target  compat: %" PRIu32 " %" PRIu32 " %" PRIu32 " (level %" PRIu32 ", build %s)\n"
            "this release changes %s and needs a maintenance window: see its CHANGELOG and "
            "docs/cluster-operations.md\n",
            ct.disk, ct.meta, ct.peer, tt->disk, tt->meta, tt->peer, target_level,
            target_build && target_build[0] ? target_build : "?", diffs[0] ? diffs : "compatibility triple");
    return 3;
}

static int prt_upgrade_check(struct cl_ctx *ctx, const uint8_t *reply, size_t len)
{
    struct cluster_upgrade_status st;
    if (cupgrade_status_decode(reply, len, &st) != 0) {
        fprintf(stderr, "tsdb cluster upgrade check: malformed UPGRADE_STATUS reply (%zu bytes)\n", len);
        return 1;
    }
    int rc = check_compat_against_status(&st, &ctx->upg_triple, ctx->upg_level, ctx->upg_build, 1);
    cupgrade_status_free(&st);
    return rc;
}

static int parse_flag_node_prepare(struct cl_ctx *ctx, int argc, char **argv, int *idx)
{
    int i = *idx;
    if (!strcmp(argv[i], "--to")) {
        if (i + 1 >= argc)
            return cl_usage(), -1;
        ctx->upg_to = argv[++i];
        *idx = i;
        return 1;
    }
    if (!strcmp(argv[i], "--for")) {
        if (i + 1 >= argc)
            return cl_usage(), -1;
        if (dur_s("--for", argv[i + 1], 86400, &ctx->prep_for_s) != 0)
            return -1;
        ctx->have_prep_for = 1;
        *idx = i + 1;
        return 1;
    }
    if (!strcmp(argv[i], "--cancel")) {
        ctx->prep_cancel = 1;
        return 1;
    }
    return 0;
}

static int enc_node_prepare(struct cl_ctx *ctx, uint8_t *req, size_t cap, size_t *req_len)
{
    uint32_t node = 0;
    if (num("node", ctx->pos[1], &node) != 0)
        return 2;
    ctx->peer = ctx->pos[0];

    if (ctx->prep_cancel) {
        if (ctx->upg_to || ctx->have_prep_for) {
            fprintf(stderr, "tsdb cluster node prepare: --cancel cannot be combined with --to or --for\n");
            return 2;
        }
        uint32_t zt[3] = {0, 0, 0};
        size_t n = cprepare_req_encode(node, 0, CLUSTER_PREPARE_CANCEL, zt, 0, req, cap);
        if (n == 0) {
            fprintf(stderr, "tsdb cluster node prepare: internal buffer too small\n");
            return 1;
        }
        *req_len = n;
        return 0;
    }

    if (!ctx->upg_to || !ctx->upg_to[0]) {
        fprintf(stderr, "tsdb cluster node prepare: give --to FILE or --cancel\n");
        return 2;
    }
    uint32_t for_s = ctx->have_prep_for ? ctx->prep_for_s : CLUSTER_PREPARE_DEFAULT_S;

    char err[1024];
    if (run_compat_probe(ctx->upg_to, &ctx->upg_triple, &ctx->upg_level, ctx->upg_build, sizeof ctx->upg_build, err,
                         sizeof err) != 0) {
        fprintf(stderr, "tsdb cluster node prepare: %s\n", err);
        return 1;
    }

    /* Check compat triple and target level against the cluster BEFORE sending NODE_PREPARE (nothing held). */
    char cur_peer[META_ADDR_MAX + 1];
    snprintf(cur_peer, sizeof cur_peer, "%s", ctx->peer);
    struct cluster_upgrade_status st;
    memset(&st, 0, sizeof st);
    int got_status = 0;
    for (int hop = 0; hop < 2; hop++) {
        int rc = 0;
        uint8_t *reply = NULL;
        size_t len = 0;
        int adm_rc = cluster_admin(cur_peer, ctx->secret, ctx->slen, CLUSTER_OP_UPGRADE_STATUS, NULL, 0, 30000, &rc,
                                   &reply, &len, err, sizeof err);
        if (adm_rc != 0) {
            fprintf(stderr, "tsdb cluster node prepare: %s\n", err);
            return adm_rc == -2 ? 2 : 1;
        }
        if (rc == CLUSTER_ERR_NOTLEADER && hop == 0 && len > 0 && len < sizeof cur_peer) {
            memcpy(cur_peer, reply, len);
            cur_peer[len] = '\0';
            free(reply);
            continue;
        }
        if (rc != 0) {
            if (len)
                fprintf(stderr, "tsdb cluster node prepare: %.*s\n", (int)len, (const char *)reply);
            fprintf(stderr, "tsdb cluster node prepare: %s\n", cluster_strerror(rc));
            free(reply);
            return 1;
        }
        if (cupgrade_status_decode(reply, len, &st) != 0) {
            fprintf(stderr, "tsdb cluster node prepare: malformed UPGRADE_STATUS reply (%zu bytes)\n", len);
            free(reply);
            return 1;
        }
        free(reply);
        got_status = 1;
        break;
    }
    if (!got_status) {
        fprintf(stderr, "tsdb cluster node prepare: could not fetch cluster compat status\n");
        return 1;
    }
    int crc = check_compat_against_status(&st, &ctx->upg_triple, ctx->upg_level, ctx->upg_build, 0);
    cupgrade_status_free(&st);
    if (crc != 0)
        return crc;

    snprintf(ctx->resolved_peer, sizeof ctx->resolved_peer, "%s", cur_peer);
    ctx->peer = ctx->resolved_peer;
    uint32_t tt[3] = {ctx->upg_triple.disk, ctx->upg_triple.meta, ctx->upg_triple.peer};
    size_t n = cprepare_req_encode(node, for_s, 0, tt, ctx->upg_level, req, cap);
    if (n == 0) {
        fprintf(stderr, "tsdb cluster node prepare: internal buffer too small\n");
        return 1;
    }
    *req_len = n;
    return 0;
}

static int enc_upgrade_status(struct cl_ctx *ctx, uint8_t *req, size_t cap, size_t *req_len)
{
    (void)req;
    (void)cap;
    ctx->peer = ctx->pos[0];
    *req_len = 0;
    return 0;
}

static int prt_upgrade_status(struct cl_ctx *ctx, const uint8_t *reply, size_t len)
{
    struct cluster_upgrade_status st;
    if (cupgrade_status_decode(reply, len, &st) != 0) {
        fprintf(stderr, "tsdb cluster upgrade status: malformed UPGRADE_STATUS reply (%zu bytes)\n", len);
        return 1;
    }
    if (ctx->json) {
        printf("{\n");
        printf("  \"view\": \"upgrade_status\",\n");
        printf("  \"cluster_triple\": {\"disk\": %" PRIu32 ", \"meta\": %" PRIu32 ", \"peer\": %" PRIu32 "},\n",
               st.cluster_triple[0], st.cluster_triple[1], st.cluster_triple[2]);
        printf("  \"cluster_version\": %" PRIu32 ",\n", st.cluster_version);
        printf("  \"self_level\": %" PRIu32 ",\n", st.self_level);
        printf("  \"mixed_builds\": %s,\n", st.mixed ? "true" : "false");
        printf("  \"mixed_seconds\": %" PRIu64 ",\n", st.mixed_seconds);
        if (st.prepared_node) {
            printf("  \"prepared\": {\"node\": %" PRIu32 ", \"ready\": %s, \"unsafe\": %s, \"until_ms\": %" PRIu64
                   ", \"triple\": {\"disk\": %" PRIu32 ", \"meta\": %" PRIu32 ", \"peer\": %" PRIu32 "}},\n",
                   st.prepared_node, st.prepared_ready ? "true" : "false", st.prepared_unsafe ? "true" : "false",
                   st.prepared_until_ms,
                   st.prepared_triple[0], st.prepared_triple[1], st.prepared_triple[2]);
        } else {
            printf("  \"prepared\": null,\n");
        }
        printf("  \"members\": [");
        for (uint32_t i = 0; i < st.nmembers; i++) {
            const struct cluster_upgrade_member *m = &st.members[i];
            printf("%s\n    {\"id\": %" PRIu32 ", \"state\": ", i ? "," : "", m->id);
            json_str(stdout, meta_member_state_name(m->state));
            printf(", \"build\": ");
            json_str_or_null(stdout, m->have_build && m->build[0] ? m->build : NULL);
            if (m->have_build) {
                printf(", \"triple\": {\"disk\": %" PRIu32 ", \"meta\": %" PRIu32 ", \"peer\": %" PRIu32 "}",
                       m->triple[0], m->triple[1], m->triple[2]);
            } else {
                printf(", \"triple\": null");
            }
            printf(", \"max_level\": %" PRIu32 ", \"rules_mask\": %" PRIu32 ", \"prepared\": %s, \"hb_age_ms\": ",
                   m->max_level, m->rules_mask, m->prepared ? "true" : "false");
            if (m->hb_age_ms == UINT64_MAX)
                printf("null}");
            else
                printf("%" PRIu64 "}", m->hb_age_ms);
        }
        printf("%s]\n}\n", st.nmembers ? "\n  " : "");
        cupgrade_status_free(&st);
        return 0;
    }

    printf("cluster compat:  %" PRIu32 " %" PRIu32 " %" PRIu32 "\n", st.cluster_triple[0], st.cluster_triple[1],
           st.cluster_triple[2]);
    printf("cluster version: %" PRIu32 " (max level %" PRIu32 ")\n", st.cluster_version, st.self_level);
    printf("mixed builds:    %s (%" PRIu64 " s)\n", st.mixed ? "yes" : "no", st.mixed_seconds);
    if (st.prepared_node) {
        printf("prepared:        node %" PRIu32 " (%s) until %" PRIu64 " ms (compat %" PRIu32 " %" PRIu32 " %" PRIu32
               ")\n",
               st.prepared_node,
               st.prepared_ready    ? "READY"
               : st.prepared_unsafe ? "not safe: run node prepare again for the reason"
                                    : "draining",
               st.prepared_until_ms,
               st.prepared_triple[0], st.prepared_triple[1], st.prepared_triple[2]);
    } else {
        printf("prepared:        -\n");
    }
    printf("\n%-6s %-10s %-24s %-12s %-6s %-10s %-9s %s\n", "NODE", "STATE", "BUILD", "COMPAT", "LEVEL", "RULES",
           "PREPARED", "HB_AGE_MS");
    for (uint32_t i = 0; i < st.nmembers; i++) {
        const struct cluster_upgrade_member *m = &st.members[i];
        char tbuf[48], lbuf[16], rbuf[16], abuf[32];
        if (m->have_build) {
            snprintf(tbuf, sizeof tbuf, "%" PRIu32 " %" PRIu32 " %" PRIu32, m->triple[0], m->triple[1], m->triple[2]);
            snprintf(lbuf, sizeof lbuf, "%" PRIu32, m->max_level);
            snprintf(rbuf, sizeof rbuf, "0x%" PRIx32, m->rules_mask);
        } else {
            snprintf(tbuf, sizeof tbuf, "-");
            snprintf(lbuf, sizeof lbuf, "-");
            snprintf(rbuf, sizeof rbuf, "-");
        }
        if (m->hb_age_ms == UINT64_MAX)
            snprintf(abuf, sizeof abuf, "-");
        else
            snprintf(abuf, sizeof abuf, "%" PRIu64, m->hb_age_ms);
        printf("%-6" PRIu32 " %-10s %-24s %-12s %-6s %-10s %-9s %s\n", m->id, meta_member_state_name(m->state),
               m->have_build && m->build[0] ? m->build : "-", tbuf, lbuf, rbuf, m->prepared ? "yes" : "-", abuf);
    }
    cupgrade_status_free(&st);
    return 0;
}

static int parse_flag_upgrade_finish(struct cl_ctx *ctx, int argc, char **argv, int *idx)
{
    int i = *idx;
    if (!strcmp(argv[i], "--without")) {
        if (i + 1 >= argc)
            return cl_usage(), -1;
        uint32_t id = 0;
        if (num("--without", argv[++i], &id) != 0)
            return -1;
        for (uint32_t j = 0; j < ctx->upg_nwithout; j++) {
            if (ctx->upg_without[j] == id) {
                fprintf(stderr, "tsdb cluster upgrade finish: duplicate --without node %" PRIu32 "\n", id);
                return -1;
            }
        }
        if (ctx->upg_nwithout >= CLUSTER_UPGRADE_WITHOUT_MAX) {
            fprintf(stderr, "tsdb cluster upgrade finish: at most %u --without nodes allowed\n",
                    (unsigned)CLUSTER_UPGRADE_WITHOUT_MAX);
            return -1;
        }
        ctx->upg_without[ctx->upg_nwithout++] = id;
        *idx = i;
        return 1;
    }
    return 0;
}

static int enc_upgrade_finish(struct cl_ctx *ctx, uint8_t *req, size_t cap, size_t *req_len)
{
    ctx->peer = ctx->pos[0];
    size_t n = cupgrade_finish_encode(ctx->upg_without, ctx->upg_nwithout, req, cap);
    if (n == 0) {
        fprintf(stderr, "tsdb cluster upgrade finish: request body too large\n");
        return 1;
    }
    *req_len = n;
    return 0;
}

/* ---- the verb table: longest word prefixes first (or matched by best nwords) ---- */

/* ---- P3 (E42, §14.3): cluster backup / list / verify / delete ---- */

static int parse_uuid_hex(const char *s, uint8_t out[16])
{
    if (!s)
        return -1;
    char clean[33];
    size_t j = 0;
    for (const char *p = s; *p; p++) {
        if (*p == '-')
            continue;
        if (j >= 32)
            return -1;
        clean[j++] = (char)tolower((unsigned char)*p);
    }
    if (j != 32)
        return -1;
    clean[32] = '\0';
    return bks_hex_decode(clean, out, 16) == 0 ? 0 : -1;
}

static int parse_u64_id(const char *s, uint64_t *out)
{
    if (!s || !s[0] || s[0] == '-' || s[0] == '+')
        return -1;
    char *end = NULL;
    errno = 0;
    unsigned long long v = strtoull(s, &end, 10);
    if (errno || !end || *end != '\0' || v == 0)
        return -1;
    *out = (uint64_t)v;
    return 0;
}

static int parse_flag_backup_offline(struct cl_ctx *ctx, int argc, char **argv, int *idx)
{
    if (strcmp(argv[*idx], "--cluster-uuid") == 0) {
        if (*idx + 1 >= argc) {
            fprintf(stderr, "tsdb cluster backup: --cluster-uuid requires a UUID\n");
            return -1;
        }
        const char *u = argv[++(*idx)];
        if (parse_uuid_hex(u, ctx->backup_uuid) != 0) {
            fprintf(stderr, "tsdb cluster backup: invalid --cluster-uuid '%s'\n", u);
            return -1;
        }
        ctx->have_backup_uuid = 1;
        return 1;
    }
    return 0;
}

static int parse_flag_backup(struct cl_ctx *ctx, int argc, char **argv, int *idx)
{
    if (strcmp(argv[*idx], "--secret-file") == 0) {
        if (*idx + 1 >= argc)
            return -1;
        ctx->secret_file = argv[++(*idx)];
        return 1;
    }
    if (strcmp(argv[*idx], "--to") == 0) {
        if (*idx + 1 >= argc) {
            fprintf(stderr, "tsdb cluster backup: --to requires a directory path\n");
            return -1;
        }
        ctx->backup_dir = argv[++(*idx)];
        return 1;
    }
    if (strcmp(argv[*idx], "--volumes") == 0) {
        if (*idx + 1 >= argc) {
            fprintf(stderr, "tsdb cluster backup: --volumes requires a comma-separated volume list\n");
            return -1;
        }
        ctx->backup_volumes = argv[++(*idx)];
        ctx->have_backup_volumes = 1;
        return 1;
    }
    if (strcmp(argv[*idx], "--wait") == 0) {
        if (*idx + 1 >= argc)
            return -1;
        uint32_t w = 0;
        if (num("--wait", argv[++(*idx)], &w) != 0)
            return -1;
        ctx->backup_wait_s = w;
        return 1;
    }
    return 0;
}

static const char *backup_vol_state_name(uint8_t st)
{
    switch (st) {
    case CBACKUP_VOL_PENDING: return "pending";
    case CBACKUP_VOL_COPYING: return "copying";
    case CBACKUP_VOL_DONE:    return "done";
    case CBACKUP_VOL_FAILED:  return "failed";
    default:                  return "unknown";
    }
}

static int enc_backup_peer(struct cl_ctx *ctx, uint8_t *req, size_t cap, size_t *req_len)
{
    (void)req;
    (void)cap;
    ctx->peer = ctx->pos[0];
    *req_len = 0;
    return 0;
}

static int prt_backup_status(struct cl_ctx *ctx, const uint8_t *reply, size_t len)
{
    (void)ctx;
    struct cbackup_status st;
    if (cbackup_status_decode(reply, len, &st) != 0) {
        fprintf(stderr, "tsdb cluster backup status: malformed status reply\n");
        return 1;
    }
    if (st.active_id) {
        printf("backup %" PRIu64 " running -> %s (bytes_copied=%" PRIu64 ")\n", st.active_id, st.dir,
               st.total_bytes_copied);
        for (uint32_t i = 0; i < st.nvols; i++)
            printf("  v%" PRIu32 ": %s (node %" PRIu32 ", attempts=%" PRIu32 ", bytes_copied=%" PRIu64 ")\n",
                   st.vols[i].volume, backup_vol_state_name(st.vols[i].state), st.vols[i].node, st.vols[i].attempts,
                   st.vols[i].bytes_copied);
    } else {
        printf("no backup is running\n");
    }
    if (st.last_backup_id)
        printf("last complete backup: %" PRIu64 "\n", st.last_backup_id);
    if (st.last_abort_id)
        printf("last aborted backup: %" PRIu64 ": %s\n", st.last_abort_id, st.last_abort_reason);
    cbackup_status_free(&st);
    return 0;
}

static int enc_backup_list(struct cl_ctx *ctx, uint8_t *req, size_t cap, size_t *req_len)
{
    (void)req;
    (void)cap;
    (void)req_len;
    const char *dir = ctx->pos[0];
    const uint8_t *uuid = ctx->have_backup_uuid ? ctx->backup_uuid : NULL;
    struct bks_backup_info *list = NULL;
    size_t n = 0;
    int rc = bks_list(dir, uuid, &list, &n);
    if (rc != 0) {
        fprintf(stderr, "tsdb cluster backup list: %s: %s\n", dir, tsdb_strerror(rc));
        return 1;
    }
    if (n == 0) {
        printf("no backups\n");
        free(list);
        return 0;
    }
    for (size_t i = 0; i < n; i++) {
        printf("id=%" PRIu64 " complete=%s volumes=%" PRIu32 " created_ms=%" PRId64 " format=%" PRIu32 "\n",
               list[i].backup_id, list[i].complete ? "yes" : "no", list[i].nvols, list[i].created_ms,
               list[i].format_version);
        char missing[200];
        uint32_t nmissing = 0;
        if (list[i].complete && bkexport_missing_volumes(dir, uuid, list[i].backup_id, missing, sizeof missing,
                                                         &nmissing) == 0 && nmissing)
            printf("  partial: does not hold volume(s) %s\n", missing);
    }
    free(list);
    return 0;
}

static int enc_backup_verify(struct cl_ctx *ctx, uint8_t *req, size_t cap, size_t *req_len)
{
    (void)req;
    (void)cap;
    (void)req_len;
    const char *dir = ctx->pos[0];
    const uint8_t *uuid = ctx->have_backup_uuid ? ctx->backup_uuid : NULL;
    uint64_t id = 0;
    if (ctx->npos >= 2) {
        if (parse_u64_id(ctx->pos[1], &id) != 0) {
            fprintf(stderr, "tsdb cluster backup verify: invalid backup ID '%s'\n", ctx->pos[1]);
            return 2;
        }
    } else {
        struct bks_backup_info *list = NULL;
        size_t n = 0;
        int lrc = bks_list(dir, uuid, &list, &n);
        if (lrc != 0) {
            fprintf(stderr, "tsdb cluster backup verify: %s: %s\n", dir, tsdb_strerror(lrc));
            return 1;
        }
        for (size_t i = n; i > 0; i--) {
            if (list[i - 1].complete) {
                id = list[i - 1].backup_id;
                break;
            }
        }
        free(list);
        if (id == 0) {
            fprintf(stderr, "tsdb cluster backup verify: %s: no complete backup found\n", dir);
            return 1;
        }
    }
    struct bks_verify_report rep;
    memset(&rep, 0, sizeof rep);
    int rc = bks_verify(dir, uuid, id, &rep);
    if (rc != 0) {
        fprintf(stderr, "tsdb cluster backup verify: backup %" PRIu64 " in %s failed: %s\n", id, dir,
                tsdb_strerror(rc));
        return 1;
    }
    printf("backup %" PRIu64 " ok: volumes=%" PRIu64 " files=%" PRIu64 " parts=%" PRIu64 " objects=%" PRIu64
           " bytes=%" PRIu64 "\n",
           id, rep.volumes, rep.files_checked, rep.parts_checked, rep.objects_checked, rep.bytes_checked);
    char missing[200];
    uint32_t nmissing = 0;
    if (bkexport_missing_volumes(dir, uuid, id, missing, sizeof missing, &nmissing) == 0 && nmissing)
        printf("note: the metadata names volume(s) this backup does not hold (taken with --volumes, or added while it "
               "ran): %s; restore-data needs --id %" PRIu64 " to restore it without them\n",
               missing, id);
    return 0;
}

static int enc_backup_delete(struct cl_ctx *ctx, uint8_t *req, size_t cap, size_t *req_len)
{
    (void)req;
    (void)cap;
    (void)req_len;
    const char *dir = ctx->pos[0];
    const uint8_t *uuid = ctx->have_backup_uuid ? ctx->backup_uuid : NULL;
    uint64_t id = 0;
    if (parse_u64_id(ctx->pos[1], &id) != 0) {
        fprintf(stderr, "tsdb cluster backup delete: invalid backup ID '%s'\n", ctx->pos[1]);
        return 2;
    }
    struct bks_delete_report rep;
    memset(&rep, 0, sizeof rep);
    int rc = bks_delete(dir, uuid, id, &rep);
    if (rc != 0) {
        fprintf(stderr, "tsdb cluster backup delete: backup %" PRIu64 " in %s failed: %s\n", id, dir,
                tsdb_strerror(rc));
        return 1;
    }
    printf("backup %" PRIu64 " deleted: files_swept=%" PRIu64 " files_kept=%" PRIu64 " objects_swept=%" PRIu64
           " objects_kept=%" PRIu64 "\n",
           id, rep.files_swept, rep.files_kept, rep.objects_swept, rep.objects_kept);
    return 0;
}

static void add_peer_unique(char peers[][META_ADDR_MAX + 1], size_t *npeers, size_t cap, const char *addr)
{
    if (!addr || !addr[0] || *npeers >= cap)
        return;
    for (size_t i = 0; i < *npeers; i++)
        if (strcmp(peers[i], addr) == 0)
            return;
    snprintf(peers[*npeers], META_ADDR_MAX + 1, "%s", addr);
    (*npeers)++;
}

static int enc_backup_run(struct cl_ctx *ctx, uint8_t *req_unused, size_t cap_unused, size_t *req_len_unused)
{
    (void)req_unused;
    (void)cap_unused;
    (void)req_len_unused;
    if (!ctx->backup_dir || !ctx->backup_dir[0]) {
        fprintf(stderr, "tsdb cluster backup: --to DIR is required\n");
        return 2;
    }
    if (!ctx->secret_file) {
        fprintf(stderr, "tsdb cluster backup: --secret-file is required\n");
        return 2;
    }
    char err[1024];
    if (cluster_read_secret(ctx->secret_file, ctx->secret, sizeof ctx->secret, &ctx->slen, err, sizeof err) != 0) {
        fprintf(stderr, "tsdb cluster backup: %s\n", err);
        return 1;
    }

    const char *peer0 = ctx->pos[0];
    uint32_t wait_s = ctx->backup_wait_s ? ctx->backup_wait_s : CBACKUP_DEFAULT_WAIT_S;

    /* Discover cluster peers from STATUS so polling survives Raft leader failover. */
    char peers[64][META_ADDR_MAX + 1];
    size_t npeers = 0;
    add_peer_unique(peers, &npeers, 64, peer0);
    {
        int src = 0;
        uint8_t *srep = NULL;
        size_t slen = 0;
        if (cluster_admin(peer0, ctx->secret, ctx->slen, CLUSTER_OP_STATUS, NULL, 0, 10000, &src, &srep, &slen, err,
                          sizeof err) == 0 &&
            src == 0) {
            struct cluster_status st;
            if (cluster_status_parse(srep, slen, &st) == 0) {
                if (st.image && st.image_len) {
                    struct meta_state sm;
                    meta_init(&sm);
                    if (meta_snapshot_decode(&sm, st.image, st.image_len) == META_OK) {
                        for (uint32_t i = 0; i < sm.nmembers; i++)
                            if (sm.members[i].peer[0])
                                add_peer_unique(peers, &npeers, 64, sm.members[i].peer);
                    }
                    meta_free(&sm);
                }
                cluster_status_free(&st);
            }
        }
        free(srep);
    }

    /* Parse optional --volumes comma-separated list (numbers or volume names). */
    uint32_t vols[256];
    uint32_t nvols = 0;
    if (ctx->have_backup_volumes) {
        if (!ctx->backup_volumes || !ctx->backup_volumes[0]) {
            fprintf(stderr, "tsdb cluster backup: --volumes list is empty\n");
            return 2;
        }
        char *copy = strdup(ctx->backup_volumes);
        if (!copy) {
            fprintf(stderr, "tsdb cluster backup: out of memory\n");
            return 1;
        }
        char *save = NULL;
        for (char *tok = strtok_r(copy, ",", &save); tok; tok = strtok_r(NULL, ",", &save)) {
            if (nvols >= 256) {
                fprintf(stderr, "tsdb cluster backup: too many volumes in --volumes\n");
                free(copy);
                return 2;
            }
            uint32_t v = 0;
            if (resolve_volume_arg("backup", tok, peer0, ctx->secret, ctx->slen, &v) != 0) {
                free(copy);
                return 1;
            }
            vols[nvols++] = v;
        }
        free(copy);
        if (nvols == 0) {
            fprintf(stderr, "tsdb cluster backup: --volumes list is empty\n");
            return 2;
        }
    }

    uint8_t req[2 + META_BACKUP_DIR_MAX + 8 + 256 * 4];
    size_t rlen = cbackup_req_encode(ctx->backup_dir, wait_s, vols, nvols, req, sizeof req);
    if (rlen == 0) {
        fprintf(stderr, "tsdb cluster backup: invalid --to path or volume list\n");
        return 2;
    }

    /* Trigger CLUSTER_OP_BACKUP (following NOTLEADER and retrying across known peers). */
    char cur[META_ADDR_MAX + 1];
    snprintf(cur, sizeof cur, "%s", peer0);
    uint64_t backup_id = 0;
    size_t peer_idx = 0;
    for (int attempt = 0; attempt < 20; attempt++) {
        int rc = 0;
        uint8_t *reply = NULL;
        size_t len = 0;
        if (cluster_admin(cur, ctx->secret, ctx->slen, CLUSTER_OP_BACKUP, req, rlen, 30000, &rc, &reply, &len, err,
                          sizeof err) != 0) {
            if (npeers > 1) {
                peer_idx = (peer_idx + 1) % npeers;
                snprintf(cur, sizeof cur, "%s", peers[peer_idx]);
                struct timespec ts = {0, 200 * 1000000L};
                nanosleep(&ts, NULL);
                continue;
            }
            fprintf(stderr, "tsdb cluster backup: %s\n", err);
            return 1;
        }
        if (rc == CLUSTER_ERR_NOTLEADER) {
            if (len > 0 && len < sizeof cur) {
                memcpy(cur, reply, len);
                cur[len] = '\0';
                add_peer_unique(peers, &npeers, 64, cur);
            } else if (npeers > 1) {
                peer_idx = (peer_idx + 1) % npeers;
                snprintf(cur, sizeof cur, "%s", peers[peer_idx]);
            }
            free(reply);
            struct timespec ts = {0, 200 * 1000000L};
            nanosleep(&ts, NULL);
            continue;
        }
        if (rc == CLUSTER_ERR_RETRY) {
            free(reply);
            struct timespec ts = {0, 250 * 1000000L};
            nanosleep(&ts, NULL);
            continue;
        }
        if (rc != 0) {
            if (len)
                fprintf(stderr, "tsdb cluster backup: %.*s\n", (int)len, (const char *)reply);
            fprintf(stderr, "tsdb cluster backup: %s\n", cluster_strerror(rc));
            free(reply);
            return 1;
        }
        if (cbackup_start_reply_decode(reply, len, &backup_id) != 0) {
            fprintf(stderr, "tsdb cluster backup: malformed backup id reply\n");
            free(reply);
            return 1;
        }
        free(reply);
        break;
    }
    if (backup_id == 0) {
        fprintf(stderr, "tsdb cluster backup: could not reach Raft leader to start backup\n");
        return 1;
    }

    printf("backup %" PRIu64 " started -> %s\n", backup_id, ctx->backup_dir);
    fflush(stdout);

    /* Poll CLUSTER_OP_BACKUP_STATUS until BACKUP_DONE commits or backup aborts/times out. */
    struct timespec start_ts;
    clock_gettime(CLOCK_MONOTONIC, &start_ts);
    /* The limit is on silence, never on the length of the backup: a first full backup of many TB runs for hours at
     * 100 MiB/s per server. wait_s is the server's own bound for a leaderless volume, so it plays no part here. */
    uint64_t silence_s = 300ULL;
#ifdef TSDB_TEST_HOOKS
    {
        const char *e = getenv("TSDB_BACKUP_SILENCE_S");
        if (e && *e)
            silence_s = strtoull(e, NULL, 10);
    }
#endif
    uint64_t last_heard_s = (uint64_t)start_ts.tv_sec;
    uint8_t prev_st[256];
    memset(prev_st, 0xff, sizeof prev_st);
    uint64_t last_total_bytes = 0;

    for (;;) {
        struct timespec now_ts;
        clock_gettime(CLOCK_MONOTONIC, &now_ts);
        if ((uint64_t)now_ts.tv_sec - last_heard_s >= silence_s) {
            fprintf(stderr,
                    "tsdb cluster backup: no answer from the Raft leader for %" PRIu64 " s; backup %" PRIu64
                    " may still be running (`tsdb cluster backup status PEER` shows it, `backup abort PEER` stops it)\n",
                    silence_s, backup_id);
            return 1;
        }
        int rc = 0;
        uint8_t *reply = NULL;
        size_t len = 0;
        if (cluster_admin(cur, ctx->secret, ctx->slen, CLUSTER_OP_BACKUP_STATUS, NULL, 0, 10000, &rc, &reply, &len,
                          err, sizeof err) != 0) {
            if (npeers > 1) {
                peer_idx = (peer_idx + 1) % npeers;
                snprintf(cur, sizeof cur, "%s", peers[peer_idx]);
            }
            struct timespec sl = {0, 250 * 1000000L};
            nanosleep(&sl, NULL);
            continue;
        }
        if (rc == CLUSTER_ERR_NOTLEADER) {
            if (len > 0 && len < sizeof cur) {
                memcpy(cur, reply, len);
                cur[len] = '\0';
                add_peer_unique(peers, &npeers, 64, cur);
            } else if (npeers > 1) {
                peer_idx = (peer_idx + 1) % npeers;
                snprintf(cur, sizeof cur, "%s", peers[peer_idx]);
            }
            free(reply);
            struct timespec sl = {0, 200 * 1000000L};
            nanosleep(&sl, NULL);
            continue;
        }
        if (rc != 0) {
            free(reply);
            struct timespec sl = {0, 250 * 1000000L};
            nanosleep(&sl, NULL);
            continue;
        }

        struct cbackup_status st;
        int drc = cbackup_status_decode(reply, len, &st);
        free(reply);
        if (drc != 0) {
            fprintf(stderr, "tsdb cluster backup: malformed status reply\n");
            return 1;
        }
        {
            struct timespec hts;
            clock_gettime(CLOCK_MONOTONIC, &hts);
            last_heard_s = (uint64_t)hts.tv_sec;
        }

        if (st.active_id == backup_id) {
            last_total_bytes = st.total_bytes_copied;
            for (uint32_t i = 0; i < st.nvols && i < 256; i++) {
                if (prev_st[i] != st.vols[i].state) {
                    prev_st[i] = st.vols[i].state;
                    printf("  v%" PRIu32 ": %s (node %" PRIu32 ", bytes_copied=%" PRIu64 ")\n", st.vols[i].volume,
                           backup_vol_state_name(st.vols[i].state), st.vols[i].node, st.vols[i].bytes_copied);
                    fflush(stdout);
                }
            }
            cbackup_status_free(&st);
            struct timespec sl = {0, 250 * 1000000L};
            nanosleep(&sl, NULL);
            continue;
        }

        if (st.active_id == 0 && st.last_backup_id == backup_id) {
            uint64_t final_bytes = st.total_bytes_copied ? st.total_bytes_copied : last_total_bytes;
            printf("backup %" PRIu64 " complete (bytes_copied=%" PRIu64 ")\n", backup_id, final_bytes);
            fflush(stdout);
            cbackup_status_free(&st);
            return 0;
        }

        if (st.last_abort_id == backup_id && st.last_abort_reason[0])
            fprintf(stderr, "tsdb cluster backup: backup %" PRIu64 " aborted: %s\n", backup_id, st.last_abort_reason);
        else
            fprintf(stderr, "tsdb cluster backup: backup %" PRIu64 " aborted\n", backup_id);
        cbackup_status_free(&st);
        return 1;
    }
}

/* ---- the verb table: longest word prefixes first (or matched by best nwords) ---- */

static const char help_restore_data[] =
    "usage: tsdb cluster restore-data PEER --from DIR [--cluster-uuid UUID] [--id ID]\n"
    "                                 [--redundancy replicas=N|ec=K+M] --secret-file F\n"
    "\n"
    "  Restore a verified physical backup from DIR into a newly initialised empty cluster (0 volumes).\n"
    "  Without --id the newest complete backup is used, and refused when it is partial (taken with --volumes, or\n"
    "  a volume was added meanwhile); with --id it restores the volumes the backup holds and names the others.\n"
    "  Preserves volume numbers and names (keeping 64-bit series IDs intact), keeps the new cluster's\n"
    "  identity, leaves orphan collection suspended until `volume gc resume`, and waits until every\n"
    "  volume is installed on its epoch-1 leader and RESTORE_END commits.\n";

static int parse_flag_restore_data(struct cl_ctx *ctx, int argc, char **argv, int *idx)
{
    int i = *idx;
    if (!strcmp(argv[i], "--from")) {
        if (i + 1 >= argc) {
            fprintf(stderr, "tsdb cluster restore-data: --from requires a directory path\n");
            return -1;
        }
        const char *d = argv[++i];
        if (!d[0] || strlen(d) >= META_BACKUP_DIR_MAX) {
            fprintf(stderr, "tsdb cluster restore-data: invalid --from path\n");
            return -1;
        }
        snprintf(ctx->restore_req.dir, sizeof ctx->restore_req.dir, "%s", d);
        *idx = i;
        return 1;
    }
    if (!strcmp(argv[i], "--cluster-uuid")) {
        if (i + 1 >= argc) {
            fprintf(stderr, "tsdb cluster restore-data: --cluster-uuid requires 32 hex chars\n");
            return -1;
        }
        if (parse_store_hex(argv[++i], ctx->restore_req.cluster_uuid) != 0)
            return -1;
        ctx->restore_req.has_uuid = 1;
        *idx = i;
        return 1;
    }
    if (!strcmp(argv[i], "--id")) {
        if (i + 1 >= argc) {
            fprintf(stderr, "tsdb cluster restore-data: --id requires a backup id\n");
            return -1;
        }
        const char *s = argv[++i];
        char *end = NULL;
        errno = 0;
        unsigned long long v = strtoull(s, &end, 10);
        if (!s[0] || !isdigit((unsigned char)s[0]) || *end || errno == ERANGE || v == 0) {
            fprintf(stderr, "tsdb cluster restore-data: --id %s: expected a positive integer\n", s);
            return -1;
        }
        ctx->restore_req.backup_id = (uint64_t)v;
        *idx = i;
        return 1;
    }
    if (!strcmp(argv[i], "--redundancy")) {
        if (i + 1 >= argc) {
            fprintf(stderr, "tsdb cluster restore-data: --redundancy requires replicas=N or ec=K+M\n");
            return -1;
        }
        const char *rv = argv[++i];
        char *end = NULL;
        if (!strncmp(rv, "replicas=", 9)) {
            uint32_t nr = 0;
            if (num("replicas=", rv + 9, &nr) != 0 || nr > META_REPLICAS_MAX) {
                fprintf(stderr, "tsdb cluster restore-data: %s: expected replicas=1..%d\n", rv, META_REPLICAS_MAX);
                return -1;
            }
            ctx->restore_req.red_override = RESTORE_RED_REPLICAS;
            ctx->restore_req.replicas = nr;
            ctx->restore_req.ec_k = 0;
            ctx->restore_req.ec_m = 0;
        } else if (!strncmp(rv, "ec=", 3)) {
            unsigned long k = strtoul(rv + 3, &end, 10), m = 0;
            int ok = end != rv + 3 && *end == '+' && isdigit((unsigned char)rv[3]);
            if (ok) {
                const char *ms = end + 1;
                m = strtoul(ms, &end, 10);
                ok = end != ms && !*end && isdigit((unsigned char)ms[0]);
            }
            if (!ok || k < 1 || k > META_EC_K_MAX || m < 1 || m > META_EC_M_MAX) {
                fprintf(stderr, "tsdb cluster restore-data: %s: expected ec=K+M with K 1..%d and M 1..%d\n", rv,
                        META_EC_K_MAX, META_EC_M_MAX);
                return -1;
            }
            ctx->restore_req.red_override = RESTORE_RED_EC;
            ctx->restore_req.ec_k = (uint8_t)k;
            ctx->restore_req.ec_m = (uint8_t)m;
            ctx->restore_req.replicas = (uint32_t)(m + 1);
        } else {
            fprintf(stderr, "tsdb cluster restore-data: %s: expected replicas=N or ec=K+M\n", rv);
            return -1;
        }
        *idx = i;
        return 1;
    }
    return 0;
}

static int enc_restore_data(struct cl_ctx *ctx, uint8_t *req, size_t cap, size_t *req_len)
{
    if (!ctx->restore_req.dir[0]) {
        fprintf(stderr, "tsdb cluster restore-data: --from DIR is required\n");
        return 2;
    }
    ctx->peer = ctx->pos[0];
    size_t n = cluster_restore_encode(&ctx->restore_req, req, cap);
    if (n == 0) {
        fprintf(stderr, "tsdb cluster restore-data: request encoding failed\n");
        return 1;
    }
    *req_len = n;
    return 0;
}

static int prt_restore_data(struct cl_ctx *ctx, const uint8_t *reply, size_t len)
{
    if (len > 0)
        printf("%.*s\n", (int)len, (const char *)reply);
    fflush(stdout);

    uint8_t *last_vstate = NULL;
    uint32_t last_nvols = 0;
    char target[META_ADDR_MAX + 1];
    snprintf(target, sizeof target, "%s", ctx->target);
    int errs = 0;

    for (;;) {
        usleep(200000);
        int rc = 0;
        uint8_t *srep = NULL;
        size_t slen = 0;
        char err[512];
        if (cluster_admin(target, ctx->secret, ctx->slen, CLUSTER_OP_RESTORE_STATUS, NULL, 0, 10000, &rc, &srep, &slen,
                          err, sizeof err) != 0) {
            if (++errs > 150) {
                fprintf(stderr, "tsdb cluster restore-data: lost contact polling status: %s\n", err);
                free(last_vstate);
                return 1;
            }
            /* Fall back to original peer in case the leader restarted. */
            if (strcmp(target, ctx->peer) != 0)
                snprintf(target, sizeof target, "%s", ctx->peer);
            continue;
        }
        if (rc == CLUSTER_ERR_NOTLEADER || rc == CLUSTER_ERR_RETRY) {
            if (rc == CLUSTER_ERR_NOTLEADER && slen > 0 && slen < sizeof target) {
                memcpy(target, srep, slen);
                target[slen] = '\0';
            } else if (strcmp(target, ctx->peer) != 0) {
                snprintf(target, sizeof target, "%s", ctx->peer);
            }
            free(srep);
            if (++errs > 150) {
                fprintf(stderr, "tsdb cluster restore-data: timed out polling status: %s\n", cluster_strerror(rc));
                free(last_vstate);
                return 1;
            }
            continue;
        }
        if (rc != 0) {
            fprintf(stderr, "tsdb cluster restore-data: status error: %s\n", cluster_strerror(rc));
            free(srep);
            free(last_vstate);
            return 1;
        }
        errs = 0;
        struct cluster_restore_status st;
        if (cluster_restore_status_decode(srep, slen, &st) != 0) {
            fprintf(stderr, "tsdb cluster restore-data: malformed status reply\n");
            free(srep);
            free(last_vstate);
            return 1;
        }
        free(srep);

        if (st.nvols > 0 && st.nvols != last_nvols) {
            uint8_t *nv = realloc(last_vstate, st.nvols);
            if (nv) {
                memset(nv, 0xff, st.nvols);
                last_vstate = nv;
                last_nvols = st.nvols;
            }
        }
        for (uint32_t i = 0; i < st.nvols; i++) {
            const struct cluster_restore_vol_status *v = &st.vols[i];
            if (!last_vstate || i >= last_nvols || last_vstate[i] != v->vstate) {
                if (last_vstate && i < last_nvols)
                    last_vstate[i] = v->vstate;
                printf("  volume %" PRIu32 " (%s): %s (leader node %" PRIu32 ", P=%" PRIu64 ")\n", v->number, v->name,
                       restore_vol_state_name(v->vstate), v->leader, v->p);
                fflush(stdout);
            }
        }
        if (st.state == RESTORE_ST_DONE) {
            char u[33];
            hex16(st.from_uuid, u);
            printf("restore complete: backup %" PRIu64 " from %s (%" PRIu32 " volume(s))\n", st.backup_id, u, st.nvols);
            fflush(stdout);
            cluster_restore_status_free(&st);
            free(last_vstate);
            return 0;
        }
        if (st.state == RESTORE_ST_FAILED) {
            fprintf(stderr, "tsdb cluster restore-data: failed: %s\n",
                    st.err[0] ? st.err : cluster_strerror(st.err_code));
            cluster_restore_status_free(&st);
            free(last_vstate);
            return 1;
        }
        if (st.state == RESTORE_ST_IDLE) {
            fprintf(stderr, "tsdb cluster restore-data: restore state unexpectedly idle (leader may have failed over before commit; retry restore-data)\n");
            cluster_restore_status_free(&st);
            free(last_vstate);
            return 1;
        }
        cluster_restore_status_free(&st);
    }
}

/* ---- zpool-style workflow verbs: create, add, offline, online, replace ---- */

static int cli_admin_follow(const char *cmd, char target[META_ADDR_MAX + 1], const uint8_t *secret, size_t slen, int op,
                            const uint8_t *req, size_t rlen, int wait_ms, uint8_t **reply_out, size_t *len_out,
                            int *rc_out, int print_err_body)
{
    char err[1024];
    uint64_t retry_dead = cli_mono_ms() + 3000ull;
    int hops = 0;
    for (;;) {
        int rc = 0;
        uint8_t *reply = NULL;
        size_t len = 0;
        int adm_rc = cluster_admin(target, secret, slen, op, req, rlen, wait_ms, &rc, &reply, &len, err, sizeof err);
        if (adm_rc != 0) {
            fprintf(stderr, "tsdb cluster %s: %s\n", cmd, err);
            return adm_rc == -2 ? 2 : 1;
        }
        if (rc == CLUSTER_ERR_NOTLEADER && hops < 3) {
            if (len > 0 && len < META_ADDR_MAX + 1) {
                memcpy(target, reply, len);
                target[len] = '\0';
                free(reply);
                hops++;
                continue;
            }
            if (len == 0 && cli_mono_ms() < retry_dead) {
                free(reply);
                (void)poll(NULL, 0, 150);
                continue;
            }
        }
        if (rc_out)
            *rc_out = rc;
        if (rc != 0) {
            if (print_err_body && len > 0)
                fprintf(stderr, "tsdb cluster %s: %.*s\n", cmd, (int)len, (const char *)reply);
            if (!rc_out)
                fprintf(stderr, "tsdb cluster %s: %s\n", cmd, cluster_strerror(rc));
            free(reply);
            return 1;
        }
        if (reply_out) {
            *reply_out = reply;
            if (len_out)
                *len_out = len;
        } else {
            free(reply);
        }
        return 0;
    }
}

static int parse_peer_addr(const char *cmd, const char *s)
{
    if (!s || !*s || strlen(s) >= META_ADDR_MAX || !strchr(s, ':')) {
        fprintf(stderr, "tsdb cluster %s: '%s': expected host:port\n", cmd, s ? s : "");
        return -1;
    }
    return 0;
}

/* Parse a zpool-style redundancy keyword (mirror, replicasN/replicas=N, raidz/raidz1/raidz2/raidz3, ecK+M/ec=K+M).
 * Returns 1 if parsed, 0 if not a redundancy keyword, -1 on invalid redundancy syntax. */
static int parse_zpool_redundancy(const char *s, uint32_t nnodes, uint32_t *replicas_out, uint32_t *ec_k_out,
                                  uint32_t *ec_m_out)
{
    if (!s || !*s)
        return 0;
    if (!strcmp(s, "mirror")) {
        *replicas_out = (nnodes == 2) ? 2u : 3u;
        *ec_k_out = 0;
        *ec_m_out = 0;
        return 1;
    }
    if (!strcmp(s, "raidz") || !strcmp(s, "raidz1")) {
        *replicas_out = 0;
        *ec_k_out = 4;
        *ec_m_out = 1;
        return 1;
    }
    if (!strcmp(s, "raidz2")) {
        *replicas_out = 0;
        *ec_k_out = 4;
        *ec_m_out = 2;
        return 1;
    }
    if (!strcmp(s, "raidz3")) {
        *replicas_out = 0;
        *ec_k_out = 4;
        *ec_m_out = 3;
        return 1;
    }
    if (!strncmp(s, "replicas=", 9) || (!strncmp(s, "replicas", 8) && isdigit((unsigned char)s[8]))) {
        const char *ns = (s[8] == '=') ? s + 9 : s + 8;
        char *end = NULL;
        unsigned long n = strtoul(ns, &end, 10);
        if (!*ns || !isdigit((unsigned char)*ns) || *end || n < 1 || n > 16) {
            fprintf(stderr, "tsdb cluster create: '%s': expected replicas=N with N 1 to 16\n", s);
            return -1;
        }
        *replicas_out = (uint32_t)n;
        *ec_k_out = 0;
        *ec_m_out = 0;
        return 1;
    }
    if (!strncmp(s, "ec=", 3) || (!strncmp(s, "ec", 2) && isdigit((unsigned char)s[2]))) {
        const char *ks = (s[2] == '=') ? s + 3 : s + 2;
        char *end = NULL;
        unsigned long k = strtoul(ks, &end, 10);
        unsigned long m = 0;
        int ok = (end != ks && *end == '+' && isdigit((unsigned char)ks[0]));
        if (ok) {
            const char *ms = end + 1;
            m = strtoul(ms, &end, 10);
            ok = (end != ms && !*end && isdigit((unsigned char)ms[0]));
        }
        if (!ok || k < 1 || k > META_EC_K_MAX || m < 1 || m > META_EC_M_MAX) {
            fprintf(stderr, "tsdb cluster create: '%s': expected ec=K+M with K 1 to %d and M 1 to %d\n", s,
                    META_EC_K_MAX, META_EC_M_MAX);
            return -1;
        }
        *replicas_out = 0;
        *ec_k_out = (uint32_t)k;
        *ec_m_out = (uint32_t)m;
        return 1;
    }
    return 0;
}

static int enc_create(struct cl_ctx *ctx, uint8_t *req_unused, size_t cap_unused, size_t *req_len_unused)
{
    (void)req_unused;
    (void)cap_unused;
    (void)req_len_unused;

    int argc = ctx->raw_argc;
    char **argv = ctx->raw_argv;
    int dry_run = 0;
    const char *secret_file = NULL;
    const char *superuser = NULL;
    const char *pwfile = NULL;
    int init_mode = META_MODE_REPLICATED;
    uint32_t wait_s = 15;
    struct meta_settings init_s;
    meta_settings_default(&init_s);
    int have_explicit_repl = 0;

    const char *prop_args[48];
    int nprops = 0;
    const char *vols[32];
    int nvols = 0;
    const char *pos[65];
    int npos = 0;

    for (int i = 2; i < argc; i++) {
        const char *a = argv[i];
        if (!strcmp(a, "-n") || !strcmp(a, "--dry-run")) {
            dry_run = 1;
        } else if (!strcmp(a, "-o") || !strncmp(a, "-o", 2)) {
            const char *kv = (a[2] != '\0') ? (a + 2) : (i + 1 < argc ? argv[++i] : NULL);
            if (!kv) {
                fprintf(stderr, "tsdb cluster create: -o requires KEY=VALUE\n");
                return 2;
            }
            size_t idx = 0;
            uint32_t val = 0;
            if (parse_setting_kv(kv, &idx, &val) != 0)
                return 2;
            meta_settings_set(&init_s, idx, val);
            if (!strcmp(meta_settings_info(idx)->name, "replication"))
                have_explicit_repl = 1;
            if (nprops < (int)(sizeof prop_args / sizeof prop_args[0]))
                prop_args[nprops++] = kv;
        } else if (!strcmp(a, "--secret-file")) {
            if (i + 1 >= argc)
                return fputs(help_create, stderr), 2;
            secret_file = argv[++i];
        } else if (!strcmp(a, "--superuser")) {
            if (i + 1 >= argc)
                return fputs(help_create, stderr), 2;
            superuser = argv[++i];
        } else if (!strcmp(a, "--password-file")) {
            if (i + 1 >= argc)
                return fputs(help_create, stderr), 2;
            pwfile = argv[++i];
        } else if (!strcmp(a, "--voters")) {
            if (i + 1 >= argc || num("--voters", argv[i + 1], &init_s.voters) != 0)
                return 2;
            i++;
        } else if (!strcmp(a, "--mode")) {
            if (i + 1 >= argc)
                return fputs(help_create, stderr), 2;
            const char *mv = argv[++i];
            if (!strcmp(mv, "replicated"))
                init_mode = META_MODE_REPLICATED;
            else if (!strcmp(mv, "shared"))
                init_mode = META_MODE_SHARED;
            else {
                fprintf(stderr, "tsdb cluster create: --mode '%s': expected replicated or shared\n", mv);
                return 2;
            }
        } else if (!strcmp(a, "--wait")) {
            if (i + 1 >= argc || dur_s("--wait", argv[i + 1], 300, &wait_s) != 0)
                return 2;
            i++;
        } else if (!strcmp(a, "--volume")) {
            if (i + 1 >= argc)
                return fputs(help_create, stderr), 2;
            const char *vn = argv[++i];
            size_t vlen = strlen(vn);
            if (vlen == 0 || vlen >= META_NAME_MAX) {
                fprintf(stderr, "tsdb cluster create: volume name '%s' must be 1 to %d bytes\n", vn,
                        META_NAME_MAX - 1);
                return 2;
            }
            for (int k = 0; k < nvols; k++) {
                if (!strcmp(vols[k], vn)) {
                    fprintf(stderr, "tsdb cluster create: duplicate --volume '%s'\n", vn);
                    return 2;
                }
            }
            if (nvols >= (int)(sizeof vols / sizeof vols[0])) {
                fprintf(stderr, "tsdb cluster create: too many --volume flags (max %zu)\n", sizeof vols / sizeof vols[0]);
                return 2;
            }
            vols[nvols++] = vn;
        } else if (a[0] == '-') {
            fprintf(stderr, "tsdb cluster create: unknown option '%s'\n", a);
            return 2;
        } else {
            if (npos >= (int)(sizeof pos / sizeof pos[0])) {
                fprintf(stderr, "tsdb cluster create: too many peers (max 64)\n");
                return 2;
            }
            pos[npos++] = a;
        }
    }

    if (npos == 0) {
        fputs(help_create, stderr);
        return 2;
    }

    int have_red = 0;
    uint32_t vol_replicas = 0, ec_k = 0, ec_m = 0;
    const char **nodes = pos;
    int nnodes = npos;

    if (!strchr(pos[0], ':')) {
        if (npos < 2) {
            fprintf(stderr, "tsdb cluster create: expected at least one NODE (host:port) after '%s'\n", pos[0]);
            return 2;
        }
        int pr = parse_zpool_redundancy(pos[0], (uint32_t)(npos - 1), &vol_replicas, &ec_k, &ec_m);
        if (pr < 0)
            return 2;
        if (pr == 0) {
            fprintf(stderr,
                    "tsdb cluster create: '%s': expected redundancy (mirror, replicas3, raidz2, ec4+2, ...) "
                    "or peer host:port\n",
                    pos[0]);
            return 2;
        }
        have_red = 1;
        nodes = pos + 1;
        nnodes = npos - 1;
    }

    for (int i = 0; i < nnodes; i++) {
        if (parse_peer_addr("create", nodes[i]) != 0)
            return 2;
        for (int j = 0; j < i; j++) {
            if (!strcmp(nodes[i], nodes[j])) {
                fprintf(stderr, "tsdb cluster create: duplicate peer '%s'\n", nodes[i]);
                return 2;
            }
        }
    }

    if (have_red) {
        if (ec_k > 0) {
            uint32_t need = ec_k + ec_m;
            if ((uint32_t)nnodes < need) {
                fprintf(stderr, "tsdb cluster create: ec=%u+%u requires at least %" PRIu32 " nodes (got %d)\n", ec_k,
                        ec_m, need, nnodes);
                return 2;
            }
        } else {
            if ((uint32_t)nnodes < vol_replicas) {
                fprintf(stderr, "tsdb cluster create: replicas=%" PRIu32 " requires at least %" PRIu32
                                " nodes (got %d)\n",
                        vol_replicas, vol_replicas, nnodes);
                return 2;
            }
            if (!have_explicit_repl) {
                init_s.replication = vol_replicas;
                if (init_s.min_isr > init_s.replication)
                    init_s.min_isr = init_s.replication;
            }
        }
    } else if (nvols > 0) {
        vol_replicas = init_s.replication;
        if ((uint32_t)nnodes < vol_replicas) {
            fprintf(stderr,
                    "tsdb cluster create: default replication=%" PRIu32 " requires at least %" PRIu32
                    " nodes (got %d); pass e.g. replicas%d or add more nodes\n",
                    vol_replicas, vol_replicas, nnodes, nnodes);
            return 2;
        }
    }

    if (init_s.young_warn_pct > init_s.young_move_pct || init_s.young_move_pct >= init_s.young_high_pct) {
        fprintf(stderr, "tsdb cluster create: young_warn_pct (%u) <= young_move_pct (%u) < young_high_pct (%u) required\n",
                init_s.young_warn_pct, init_s.young_move_pct, init_s.young_high_pct);
        return 2;
    }
    if (init_s.rebuild_max > 16 || init_s.transfer_wait_ms < 100 || init_s.transfer_wait_ms > 60000) {
        fprintf(stderr, "tsdb cluster create: rebuild_max is at most 16, transfer_wait_ms 100 to 60000\n");
        return 2;
    }
    if (init_s.heartbeat_ms >= init_s.node_timeout_ms || init_s.min_isr > init_s.replication) {
        fprintf(stderr, "tsdb cluster create: heartbeat_ms must be below node_timeout_ms, min_isr at most replication\n");
        return 2;
    }
    if ((superuser != NULL) != (pwfile != NULL)) {
        fprintf(stderr, "tsdb cluster create: --superuser and --password-file must be given together\n");
        return 2;
    }
    if (superuser && cluster_user_first_check(superuser, pwfile) != 0)
        return 2;

    char red_str[32];
    if (have_red && ec_k > 0)
        snprintf(red_str, sizeof red_str, "ec=%u+%u", ec_k, ec_m);
    else if (have_red)
        snprintf(red_str, sizeof red_str, "replicas=%" PRIu32, vol_replicas);
    else
        snprintf(red_str, sizeof red_str, "replicas=%" PRIu32 " (default)", init_s.replication);

    if (dry_run) {
        puts("plan: create cluster (dry run -- no changes made)");
        printf("  topology:    %d node%s, %s (voters max: %" PRIu32 ", mode: %s)\n", nnodes, nnodes == 1 ? "" : "s",
               red_str, init_s.voters, init_mode == META_MODE_SHARED ? "shared" : "replicated");
        printf("  init:        %s (node 1, initial Raft leader)\n", nodes[0]);
        if (superuser)
            printf("  superuser:   %s (password file: %s)\n", superuser, pwfile);
        if (nnodes > 1) {
            printf("  join:        %s\n", nodes[1]);
            for (int i = 2; i < nnodes; i++)
                printf("               %s\n", nodes[i]);
        }
        if (nprops > 0) {
            printf("  properties: ");
            for (int i = 0; i < nprops; i++)
                printf(" %s", prop_args[i]);
            putchar('\n');
        }
        if (nvols > 0) {
            printf("  volumes:     %s (%s)\n", vols[0], red_str);
            for (int i = 1; i < nvols; i++)
                printf("               %s (%s)\n", vols[i], red_str);
        } else if (have_red && ec_k > 0) {
            printf("  volumes:     (none; create later with `tsdb cluster volume add %s NAME --redundancy %s`)\n",
                   nodes[0], red_str);
        }
        return 0;
    }

    if (!secret_file) {
        fprintf(stderr, "tsdb cluster create: --secret-file is required\n");
        return 2;
    }
    uint8_t secret[CLUSTER_SECRET_MAX];
    size_t slen = 0;
    char err[1024];
    if (cluster_read_secret(secret_file, secret, sizeof secret, &slen, err, sizeof err) != 0) {
        fprintf(stderr, "tsdb cluster create: %s\n", err);
        return 1;
    }

    char target[META_ADDR_MAX + 1];
    snprintf(target, sizeof target, "%s", nodes[0]);

    /* 1. Initialise node 1 */
    uint8_t req[512];
    size_t rlen = cluster_settings_encode(&init_s, init_mode, req);
    int rc = 0;
    int frc = cli_admin_follow("create (init)", target, secret, slen, CLUSTER_OP_INIT, req, rlen, 30000, NULL, NULL,
                               &rc, 1);
    if (frc != 0) {
        if (rc != 0)
            fprintf(stderr, "tsdb cluster create: init %s failed: %s\n", nodes[0], cluster_strerror(rc));
        return frc;
    }
    printf("initialised node 1 at %s\n", target);

    /* 2. Optional first superuser */
    if (superuser) {
        if (cluster_user_add_first(target, secret, slen, superuser, pwfile) != 0) {
            fprintf(stderr, "tsdb cluster create: cluster initialised without superuser '%s'\n", superuser);
            return 1;
        }
    }

    /* 3. Join remaining nodes */
    uint64_t deadline = cli_mono_ms() + (uint64_t)wait_s * 1000ull;
    for (int i = 1; i < nnodes; i++) {
        size_t n = strlen(nodes[i]);
        req[0] = (uint8_t)n;
        req[1] = (uint8_t)(n >> 8);
        memcpy(req + 2, nodes[i], n);
        rlen = 2 + n;

        int added = 0;
        for (;;) {
            rc = 0;
            uint8_t *rep = NULL;
            size_t replen = 0;
            int adm_rc = cluster_admin(target, secret, slen, CLUSTER_OP_NODE_ADD, req, rlen, 30000, &rc, &rep, &replen,
                                       err, sizeof err);
            if (adm_rc != 0) {
                fprintf(stderr, "tsdb cluster create: join %s: %s\n", nodes[i], err);
                return adm_rc == -2 ? 2 : 1;
            }
            if (rc == CLUSTER_ERR_NOTLEADER) {
                if (replen > 0 && replen < sizeof target) {
                    memcpy(target, rep, replen);
                    target[replen] = '\0';
                }
                free(rep);
                if (cli_mono_ms() >= deadline) {
                    fprintf(stderr, "tsdb cluster create: timed out waiting for Raft leader while joining %s\n",
                            nodes[i]);
                    return 1;
                }
                (void)poll(NULL, 0, 150);
                continue;
            }
            if (rc == CLUSTER_ERR_RETRY) {
                free(rep);
                if (cli_mono_ms() >= deadline) {
                    fprintf(stderr, "tsdb cluster create: timed out retrying join of %s\n", nodes[i]);
                    return 1;
                }
                (void)poll(NULL, 0, 150);
                continue;
            }
            if (rc != 0) {
                if (replen > 0)
                    fprintf(stderr, "tsdb cluster create: join %s: %.*s\n", nodes[i], (int)replen, (const char *)rep);
                fprintf(stderr, "tsdb cluster create: join %s failed: %s\n", nodes[i], cluster_strerror(rc));
                free(rep);
                return 1;
            }
            free(rep);
            added = 1;
            break;
        }
        if (added)
            printf("added %s\n", nodes[i]);
    }

    /* 4. Wait for quorum, all nodes UP (and chunk stores UP if creating EC volumes) */
    if (nnodes > 1 || nvols > 0) {
        for (;;) {
            int src = 0;
            uint8_t *srep = NULL;
            size_t slen_rep = 0;
            int adm_rc = cluster_admin(target, secret, slen, CLUSTER_OP_STATUS, NULL, 0, 10000, &src, &srep, &slen_rep,
                                       err, sizeof err);
            int ready = 0;
            uint32_t up_nodes = 0, up_vol = 0, up_chunk = 0, up_voters_ok = 0;
            int has_quorum = 0;
            uint32_t cur_leader = 0, voters_up = 0, voters_want = 1;
            if (adm_rc == 0 && src == 0) {
                struct cluster_status st;
                if (cluster_status_parse(srep, slen_rep, &st) == 0) {
                    struct meta_state m;
                    meta_init(&m);
                    int have_meta = st.image_len && meta_snapshot_decode(&m, st.image, st.image_len) == META_OK;
                    if (have_meta && m.initialised) {
                        struct cl_quorum_info qi;
                        compute_quorum(&st, &m, 1, &qi);
                        has_quorum = qi.has_quorum;
                        cur_leader = st.leader;
                        voters_up = qi.voters_up;
                        if (cur_leader) {
                            const struct meta_member *lm = meta_member(&m, cur_leader);
                            if (lm && lm->peer[0])
                                snprintf(target, sizeof target, "%s", lm->peer);
                        }
                        for (uint32_t i = 0; i < m.nmembers; i++) {
                            const struct meta_member *mb = &m.members[i];
                            if (mb->state != META_UP)
                                continue;
                            up_nodes++;
                            if (mb->flags & META_MF_VOTER_OK)
                                up_voters_ok++;
                            if (mb->flags & META_MF_VOLUMES_OK)
                                up_vol++;
                            int has_chunk = 0;
                            for (uint32_t d = 0; d < mb->ndisks && d < META_DISKS_MAX; d++) {
                                if (mb->disks[d].state == META_STORE_UP && (mb->disks[d].uses & META_DISK_USE_CHUNK))
                                    has_chunk = 1;
                            }
                            if (has_chunk)
                                up_chunk++;
                        }
                        uint32_t vmax = up_voters_ok < m.set.voters ? up_voters_ok : m.set.voters;
                        voters_want = (vmax == 0) ? 1u : ((vmax & 1u) ? vmax : vmax - 1u);
                        ready = (has_quorum && cur_leader != 0 && up_nodes >= (uint32_t)nnodes &&
                                 qi.nvoters >= voters_want && qi.voters_up >= voters_want);
                        if (ready && nvols > 0) {
                            if (ec_k > 0)
                                ready = (up_chunk >= ec_k + ec_m && up_vol >= ec_m + 1);
                            else
                                ready = (up_vol >= vol_replicas);
                        }
                    }
                    meta_free(&m);
                    cluster_status_free(&st);
                }
            }
            free(srep);
            if (ready)
                break;
            if (cli_mono_ms() >= deadline) {
                fprintf(stderr,
                        "tsdb cluster create: timed out after %" PRIu32 "s waiting for cluster readiness "
                        "(quorum=%s, leader=%" PRIu32 ", voters=%" PRIu32 "/%" PRIu32 ", up=%" PRIu32
                        "/%d, vol_ok=%" PRIu32 ", chunk_up=%" PRIu32 ")\n",
                        wait_s, has_quorum ? "yes" : "no", cur_leader, voters_up, voters_want, up_nodes, nnodes,
                        up_vol, up_chunk);
                return 1;
            }
            (void)poll(NULL, 0, 150);
        }
    }

    /* 5. Create requested volumes */
    for (int v = 0; v < nvols; v++) {
        int vop = ec_k ? CLUSTER_OP_VOLUME_ADD_EC : CLUSTER_OP_VOLUME_ADD;
        rlen = ec_k ? cluster_volume_add_ec_encode(vols[v], 0, (uint8_t)ec_k, (uint8_t)ec_m, req)
                    : cluster_volume_add_encode(vols[v], vol_replicas, req);
        uint8_t *vrep = NULL;
        size_t vlen = 0;
        rc = 0;
        uint64_t v_dead = cli_mono_ms() + 5000ull;
        for (;;) {
            int adm_rc =
                cluster_admin(target, secret, slen, vop, req, rlen, 30000, &rc, &vrep, &vlen, err, sizeof err);
            if (adm_rc != 0) {
                fprintf(stderr, "tsdb cluster create: volume %s: %s\n", vols[v], err);
                return adm_rc == -2 ? 2 : 1;
            }
            if (rc == CLUSTER_ERR_NOTLEADER) {
                if (vlen > 0 && vlen < sizeof target) {
                    memcpy(target, vrep, vlen);
                    target[vlen] = '\0';
                }
                free(vrep);
                vrep = NULL;
                if (cli_mono_ms() >= v_dead) {
                    fprintf(stderr, "tsdb cluster create: volume %s: no leader\n", vols[v]);
                    return 1;
                }
                (void)poll(NULL, 0, 150);
                continue;
            }
            if ((rc == CLUSTER_ERR_RETRY || rc == CLUSTER_ERR_FEW) && cli_mono_ms() < v_dead) {
                free(vrep);
                vrep = NULL;
                (void)poll(NULL, 0, 150);
                continue;
            }
            if (rc != 0) {
                if (vlen > 0)
                    fprintf(stderr, "tsdb cluster create: volume %s: %.*s\n", vols[v], (int)vlen, (const char *)vrep);
                fprintf(stderr, "tsdb cluster create: volume %s failed: %s\n", vols[v], cluster_strerror(rc));
                free(vrep);
                return 1;
            }
            break;
        }
        uint32_t vnum = 0;
        for (size_t k = 0; k < 4 && k < vlen; k++)
            vnum |= (uint32_t)vrep[k] << (8 * k);
        free(vrep);
        printf("created volume %s (number %" PRIu32 ", %s)\n", vols[v], vnum, red_str);
    }

    /* 6. Print final zpool-style tree status */
    uint8_t *frep = NULL;
    size_t flen = 0;
    rc = 0;
    if (cli_admin_follow("create (status)", target, secret, slen, CLUSTER_OP_STATUS, NULL, 0, 10000, &frep, &flen, &rc,
                         0) == 0) {
        struct cluster_status st;
        if (cluster_status_parse(frep, flen, &st) == 0) {
            putchar('\n');
            print_status_tree(&st);
            cluster_status_free(&st);
        }
        free(frep);
    }
    return 0;
}

static int enc_add(struct cl_ctx *ctx, uint8_t *req_unused, size_t cap_unused, size_t *req_len_unused)
{
    (void)req_unused;
    (void)cap_unused;
    (void)req_len_unused;

    int argc = ctx->raw_argc;
    char **argv = ctx->raw_argv;
    const char *secret_file = NULL;
    const char *pos[65];
    int npos = 0;

    for (int i = 2; i < argc; i++) {
        if (!strcmp(argv[i], "--secret-file")) {
            if (i + 1 >= argc)
                return fputs(help_add, stderr), 2;
            secret_file = argv[++i];
        } else if (argv[i][0] == '-') {
            fprintf(stderr, "tsdb cluster add: unknown option '%s'\n", argv[i]);
            return 2;
        } else {
            if (npos >= (int)(sizeof pos / sizeof pos[0])) {
                fprintf(stderr, "tsdb cluster add: too many peers (max 64)\n");
                return 2;
            }
            pos[npos++] = argv[i];
        }
    }
    if (npos < 2) {
        fputs(help_add, stderr);
        return 2;
    }
    for (int i = 0; i < npos; i++) {
        if (parse_peer_addr("add", pos[i]) != 0)
            return 2;
    }
    if (!secret_file) {
        fprintf(stderr, "tsdb cluster add: --secret-file is required\n");
        return 2;
    }

    uint8_t secret[CLUSTER_SECRET_MAX];
    size_t slen = 0;
    char err[1024];
    if (cluster_read_secret(secret_file, secret, sizeof secret, &slen, err, sizeof err) != 0) {
        fprintf(stderr, "tsdb cluster add: %s\n", err);
        return 1;
    }

    char target[META_ADDR_MAX + 1];
    snprintf(target, sizeof target, "%s", pos[0]);
    for (int i = 1; i < npos; i++) {
        uint8_t req[META_ADDR_MAX + 4];
        size_t n = strlen(pos[i]);
        req[0] = (uint8_t)n;
        req[1] = (uint8_t)(n >> 8);
        memcpy(req + 2, pos[i], n);
        int frc = cli_admin_follow("add", target, secret, slen, CLUSTER_OP_NODE_ADD, req, 2 + n, 30000, NULL, NULL,
                                   NULL, 1);
        if (frc != 0)
            return frc;
        printf("added %s\n", pos[i]);
    }
    return 0;
}

static int enc_offline(struct cl_ctx *ctx, uint8_t *req_unused, size_t cap_unused, size_t *req_len_unused)
{
    (void)req_unused;
    (void)cap_unused;
    (void)req_len_unused;

    int argc = ctx->raw_argc;
    char **argv = ctx->raw_argv;
    const char *secret_file = NULL;
    uint32_t hold_for_s = 1800; /* default 30m maintenance hold */
    int mode = 0; /* 0 = default hold, 1 = --for, 2 = --drain, 3 = --out */
    const char *pos[4];
    int npos = 0;

    for (int i = 2; i < argc; i++) {
        if (!strcmp(argv[i], "--secret-file")) {
            if (i + 1 >= argc)
                return fputs(help_offline, stderr), 2;
            secret_file = argv[++i];
        } else if (!strcmp(argv[i], "--for")) {
            if (mode != 0) {
                fprintf(stderr, "tsdb cluster offline: give at most one of --for, --drain, or --out\n");
                return 2;
            }
            if (i + 1 >= argc || dur_s("--for", argv[i + 1], 86400, &hold_for_s) != 0)
                return 2;
            mode = 1;
            i++;
        } else if (!strcmp(argv[i], "--drain")) {
            if (mode != 0) {
                fprintf(stderr, "tsdb cluster offline: give at most one of --for, --drain, or --out\n");
                return 2;
            }
            mode = 2;
        } else if (!strcmp(argv[i], "--out")) {
            if (mode != 0) {
                fprintf(stderr, "tsdb cluster offline: give at most one of --for, --drain, or --out\n");
                return 2;
            }
            mode = 3;
        } else if (argv[i][0] == '-') {
            fprintf(stderr, "tsdb cluster offline: unknown option '%s'\n", argv[i]);
            return 2;
        } else {
            if (npos >= 4)
                return fputs(help_offline, stderr), 2;
            pos[npos++] = argv[i];
        }
    }
    if (npos != 2) {
        fputs(help_offline, stderr);
        return 2;
    }
    uint32_t node = 0;
    if (num("NODE", pos[1], &node) != 0)
        return 2;
    if (!secret_file) {
        fprintf(stderr, "tsdb cluster offline: --secret-file is required\n");
        return 2;
    }

    uint8_t secret[CLUSTER_SECRET_MAX];
    size_t slen = 0;
    char err[1024];
    if (cluster_read_secret(secret_file, secret, sizeof secret, &slen, err, sizeof err) != 0) {
        fprintf(stderr, "tsdb cluster offline: %s\n", err);
        return 1;
    }

    char target[META_ADDR_MAX + 1];
    snprintf(target, sizeof target, "%s", pos[0]);
    uint8_t req[64];
    size_t rlen = 0;
    int op = CLUSTER_OP_NODE_HOLD;
    if (mode == 2) {
        op = CLUSTER_OP_NODE_DRAIN;
        rlen = cluster_node_drain_encode(node, 0, req);
    } else if (mode == 3) {
        op = CLUSTER_OP_NODE_OUT;
        rlen = cluster_node_op_encode(node, req);
    } else {
        op = CLUSTER_OP_NODE_HOLD;
        rlen = cluster_node_hold_encode(node, hold_for_s, 0, req);
    }

    uint8_t *rep = NULL;
    size_t replen = 0;
    int frc = cli_admin_follow("offline", target, secret, slen, op, req, rlen, 30000, &rep, &replen, NULL, 1);
    if (frc != 0)
        return frc;
    printf("%.*s\n", (int)replen, (const char *)rep);
    free(rep);
    return 0;
}

static int enc_online(struct cl_ctx *ctx, uint8_t *req_unused, size_t cap_unused, size_t *req_len_unused)
{
    (void)req_unused;
    (void)cap_unused;
    (void)req_len_unused;

    int argc = ctx->raw_argc;
    char **argv = ctx->raw_argv;
    const char *secret_file = NULL;
    const char *pos[4];
    int npos = 0;

    for (int i = 2; i < argc; i++) {
        if (!strcmp(argv[i], "--secret-file")) {
            if (i + 1 >= argc)
                return fputs(help_online, stderr), 2;
            secret_file = argv[++i];
        } else if (argv[i][0] == '-') {
            fprintf(stderr, "tsdb cluster online: unknown option '%s'\n", argv[i]);
            return 2;
        } else {
            if (npos >= 4)
                return fputs(help_online, stderr), 2;
            pos[npos++] = argv[i];
        }
    }
    if (npos != 2) {
        fputs(help_online, stderr);
        return 2;
    }
    uint32_t node = 0;
    if (num("NODE", pos[1], &node) != 0)
        return 2;
    if (!secret_file) {
        fprintf(stderr, "tsdb cluster online: --secret-file is required\n");
        return 2;
    }

    uint8_t secret[CLUSTER_SECRET_MAX];
    size_t slen = 0;
    char err[1024];
    if (cluster_read_secret(secret_file, secret, sizeof secret, &slen, err, sizeof err) != 0) {
        fprintf(stderr, "tsdb cluster online: %s\n", err);
        return 1;
    }

    char target[META_ADDR_MAX + 1];
    snprintf(target, sizeof target, "%s", pos[0]);
    struct meta_state m;
    meta_init(&m);
    uint32_t self_id = 0, leader_id = 0;
    if (fetch_meta_state(target, secret, slen, &m, &self_id, &leader_id, err, sizeof err) != 0) {
        fprintf(stderr, "tsdb cluster online: %s\n", err);
        meta_free(&m);
        return 1;
    }
    if (leader_id && leader_id != self_id) {
        const struct meta_member *lm = meta_member(&m, leader_id);
        if (lm && lm->peer[0]) {
            snprintf(target, sizeof target, "%s", lm->peer);
            struct meta_state ml;
            meta_init(&ml);
            if (fetch_meta_state(target, secret, slen, &ml, NULL, NULL, err, sizeof err) == 0) {
                meta_free(&m);
                m = ml;
            } else {
                meta_free(&ml);
            }
        }
    }
    const struct meta_member *mb = meta_member(&m, node);
    if (!mb) {
        fprintf(stderr, "tsdb cluster online: unknown node %" PRIu32 "\n", node);
        meta_free(&m);
        return 1;
    }
    int is_draining = (mb->state == META_DRAINING);
    meta_free(&m);

    uint8_t req[64];
    size_t rlen = 0;
    int op = is_draining ? CLUSTER_OP_NODE_DRAIN : CLUSTER_OP_NODE_HOLD;
    if (is_draining)
        rlen = cluster_node_drain_encode(node, CLUSTER_DRAIN_CANCEL, req);
    else
        rlen = cluster_node_hold_encode(node, 0, CLUSTER_HOLD_RELEASE, req);

    uint8_t *rep = NULL;
    size_t replen = 0;
    int frc = cli_admin_follow("online", target, secret, slen, op, req, rlen, 30000, &rep, &replen, NULL, 1);
    if (frc != 0)
        return frc;
    printf("%.*s\n", (int)replen, (const char *)rep);
    free(rep);
    return 0;
}

static int enc_replace(struct cl_ctx *ctx, uint8_t *req_unused, size_t cap_unused, size_t *req_len_unused)
{
    (void)req_unused;
    (void)cap_unused;
    (void)req_len_unused;

    int argc = ctx->raw_argc;
    char **argv = ctx->raw_argv;
    const char *secret_file = NULL;
    int cancel = 0, disk_force = 0;
    const char *pos[4];
    int npos = 0;

    for (int i = 2; i < argc; i++) {
        if (!strcmp(argv[i], "--secret-file")) {
            if (i + 1 >= argc)
                return fputs(help_replace, stderr), 2;
            secret_file = argv[++i];
        } else if (!strcmp(argv[i], "--cancel")) {
            cancel = 1;
        } else if (!strcmp(argv[i], "--force")) {
            disk_force = 1;
        } else if (argv[i][0] == '-') {
            fprintf(stderr, "tsdb cluster replace: unknown option '%s'\n", argv[i]);
            return 2;
        } else {
            if (npos >= 4)
                return fputs(help_replace, stderr), 2;
            pos[npos++] = argv[i];
        }
    }

    uint8_t req[64];
    size_t rlen = 0;
    int op = CLUSTER_OP_NODE_REPLACE;

    if (cancel) {
        if (npos != 2) {
            fputs(help_replace, stderr);
            return 2;
        }
        uint32_t old_node = 0;
        if (num("OLD", pos[1], &old_node) != 0)
            return 2;
        if (disk_force) {
            fprintf(stderr, "tsdb cluster replace: --force belongs to the replace of a disk STORE\n");
            return 2;
        }
        rlen = cluster_node_replace_cancel_encode(old_node, req);
    } else {
        if (npos != 3) {
            fputs(help_replace, stderr);
            return 2;
        }
        uint32_t node_a = 0;
        if (num("NODE", pos[1], &node_a) != 0)
            return 2;
        uint8_t sid[16];
        if (strlen(pos[2]) == 32 && parse_hex16(pos[2], sid) == 0) {
            op = CLUSTER_OP_DISK_REPLACE;
            rlen = cluster_disk_replace_encode(node_a, sid, disk_force ? CLUSTER_DISK_REPLACE_FORCE : 0, req);
        } else {
            uint32_t node_b = 0;
            if (num("NEW", pos[2], &node_b) != 0) {
                fprintf(stderr,
                        "tsdb cluster replace: '%s': expected a NEW node number or a 32-hex disk STORE id\n", pos[2]);
                return 2;
            }
            if (node_a == node_b) {
                fprintf(stderr, "tsdb cluster replace: OLD and NEW must be different nodes\n");
                return 2;
            }
            if (disk_force) {
                fprintf(stderr, "tsdb cluster replace: --force belongs to the replace of a disk STORE\n");
                return 2;
            }
            op = CLUSTER_OP_NODE_REPLACE;
            rlen = cluster_node_replace_encode(node_a, node_b, req);
        }
    }

    if (!secret_file) {
        fprintf(stderr, "tsdb cluster replace: --secret-file is required\n");
        return 2;
    }
    uint8_t secret[CLUSTER_SECRET_MAX];
    size_t slen = 0;
    char err[1024];
    if (cluster_read_secret(secret_file, secret, sizeof secret, &slen, err, sizeof err) != 0) {
        fprintf(stderr, "tsdb cluster replace: %s\n", err);
        return 1;
    }

    char target[META_ADDR_MAX + 1];
    snprintf(target, sizeof target, "%s", pos[0]);
    uint8_t *rep = NULL;
    size_t replen = 0;
    int frc = cli_admin_follow("replace", target, secret, slen, op, req, rlen, 30000, &rep, &replen, NULL, 1);
    if (frc != 0)
        return frc;
    printf("%.*s\n", (int)replen, (const char *)rep);
    free(rep);
    return 0;
}

/* ---- ZFS-inspired `tsdb cluster iostat PEER [options] [INTERVAL [COUNT]]` ---- */

static const char help_iostat[] =
    "usage: tsdb cluster iostat PEER [-v|--verbose] [-l|--latency] [-q|--queue] [-p|--parsable]\n"
    "                           [--json] [--node N] --secret-file F [INTERVAL [COUNT]]\n"
    "\n"
    "  Display cluster, per-node, and per-disk I/O statistics (inspired by `zpool iostat`).\n"
    "  Covers foreground WAL/part writes & syncs, young-part read bytes, and chunk-store\n"
    "  network puts/commits/reads (background scrub, stripe rebuild, and local drain I/O excluded).\n"
    "  First sample shows cumulative totals/averages since server start; when INTERVAL (seconds)\n"
    "  is given, subsequent samples report per-second interval deltas until COUNT samples or Ctrl-C.\n"
    "\n"
    "  -v, --verbose     show individual disks under each node\n"
    "  -l, --latency     show average read, write, and sync wait latencies\n"
    "  -q, --queue       show active and queued I/O depths (act_r, act_w, que_r, que_w)\n"
    "  -p, --parsable    print exact numeric values (bytes, ops/s, microseconds)\n"
    "  --json            emit JSON (one object per sample; NDJSON when repeating)\n"
    "  --node N          restrict output to member node N\n"
    "  INTERVAL          sampling interval in seconds (integer or decimal > 0)\n"
    "  COUNT             number of samples to print (default 1 without INTERVAL, infinite with it)\n";

static volatile sig_atomic_t g_iostat_stop;

static void iostat_on_sig(int sig)
{
    (void)sig;
    g_iostat_stop = 1;
}

struct iostat_prev_ent {
    uint32_t node;
    uint8_t store_id[16];
    uint64_t read_ops;
    uint64_t write_ops;
    uint64_t sync_ops;
    uint64_t read_bytes;
    uint64_t write_bytes;
    uint64_t read_wait_ns;
    uint64_t write_wait_ns;
    uint64_t sync_wait_ns;
};

struct iostat_metrics {
    uint64_t alloc;
    uint64_t free;
    uint64_t read_ops;
    uint64_t write_ops;
    uint64_t sync_ops;
    uint64_t read_bytes;
    uint64_t write_bytes;
    uint64_t read_wait_ns;
    uint64_t write_wait_ns;
    uint64_t sync_wait_ns;
    uint32_t act_r;
    uint32_t act_w;
    uint32_t que_r;
    uint32_t que_w;
};

static uint64_t iostat_delta64(uint64_t cur, uint64_t prev)
{
    return cur >= prev ? cur - prev : cur;
}

static void iostat_metrics_add(struct iostat_metrics *dst, const struct iostat_metrics *src)
{
    dst->alloc = status_add_sat(dst->alloc, src->alloc);
    dst->free = status_add_sat(dst->free, src->free);
    dst->read_ops += src->read_ops;
    dst->write_ops += src->write_ops;
    dst->sync_ops += src->sync_ops;
    dst->read_bytes += src->read_bytes;
    dst->write_bytes += src->write_bytes;
    dst->read_wait_ns += src->read_wait_ns;
    dst->write_wait_ns += src->write_wait_ns;
    dst->sync_wait_ns += src->sync_wait_ns;
    dst->act_r += src->act_r;
    dst->act_w += src->act_w;
    dst->que_r += src->que_r;
    dst->que_w += src->que_w;
}

static void iostat_fmt_bytes(uint64_t v, int parsable, char *buf, size_t cap)
{
    if (parsable) {
        snprintf(buf, cap, "%" PRIu64, v);
        return;
    }
    static const char u[] = {'B', 'K', 'M', 'G', 'T', 'P'};
    double d = (double)v;
    int i = 0;
    while (d >= 1024.0 && i < 5) {
        d /= 1024.0;
        i++;
    }
    if (i == 0)
        snprintf(buf, cap, "%" PRIu64, v);
    else if (d >= 100.0)
        snprintf(buf, cap, "%.0f%c", d, u[i]);
    else if (d >= 10.0)
        snprintf(buf, cap, "%.1f%c", d, u[i]);
    else
        snprintf(buf, cap, "%.2f%c", d, u[i]);
}

static void iostat_fmt_rate_bytes(double bps, int parsable, char *buf, size_t cap)
{
    if (parsable) {
        snprintf(buf, cap, "%.0f", bps);
        return;
    }
    iostat_fmt_bytes(bps > 0.5 ? (uint64_t)(bps + 0.5) : 0u, 0, buf, cap);
}

static void iostat_fmt_ops(double ops, int parsable, char *buf, size_t cap)
{
    if (parsable) {
        if (ops == (double)(uint64_t)ops)
            snprintf(buf, cap, "%" PRIu64, (uint64_t)ops);
        else
            snprintf(buf, cap, "%.2f", ops);
        return;
    }
    if (ops < 0.05) {
        snprintf(buf, cap, "0");
        return;
    }
    if (ops >= 1000000.0)
        snprintf(buf, cap, "%.2fM", ops / 1000000.0);
    else if (ops >= 1000.0)
        snprintf(buf, cap, "%.1fK", ops / 1000.0);
    else if (ops >= 10.0 || ops == (double)(uint64_t)ops)
        snprintf(buf, cap, "%.0f", ops);
    else
        snprintf(buf, cap, "%.1f", ops);
}

static void iostat_fmt_wait(uint64_t wait_ns, uint64_t ops, int parsable, char *buf, size_t cap)
{
    if (ops == 0) {
        snprintf(buf, cap, "%s", parsable ? "0" : "-");
        return;
    }
    double ns = (double)wait_ns / (double)ops;
    if (parsable) {
        snprintf(buf, cap, "%.1f", ns / 1000.0);
        return;
    }
    if (ns < 1000.0)
        snprintf(buf, cap, "%.0fns", ns);
    else if (ns < 1000000.0) {
        double us = ns / 1000.0;
        snprintf(buf, cap, us >= 100.0 ? "%.0fus" : "%.1fus", us);
    } else if (ns < 1000000000.0) {
        double ms = ns / 1000000.0;
        snprintf(buf, cap, ms >= 100.0 ? "%.0fms" : "%.2fms", ms);
    } else {
        snprintf(buf, cap, "%.2fs", ns / 1000000000.0);
    }
}

static void iostat_print_row(const char *label, const struct iostat_metrics *m, int is_delta, double dt, int show_lat,
                             int show_q, int parsable)
{
    double div = is_delta && dt > 0.0 ? dt : 1.0;
    char sa[24], sf[24], sro[24], swo[24], srb[24], swb[24];
    iostat_fmt_bytes(m->alloc, parsable, sa, sizeof sa);
    iostat_fmt_bytes(m->free, parsable, sf, sizeof sf);
    iostat_fmt_ops((double)m->read_ops / div, parsable, sro, sizeof sro);
    iostat_fmt_ops((double)m->write_ops / div, parsable, swo, sizeof swo);
    iostat_fmt_rate_bytes((double)m->read_bytes / div, parsable, srb, sizeof srb);
    iostat_fmt_rate_bytes((double)m->write_bytes / div, parsable, swb, sizeof swb);
    printf("%-22s %7s %7s %7s %7s %7s %7s", label, sa, sf, sro, swo, srb, swb);
    if (show_lat) {
        char srw[24], sww[24], ssw[24];
        iostat_fmt_wait(m->read_wait_ns, m->read_ops, parsable, srw, sizeof srw);
        iostat_fmt_wait(m->write_wait_ns, m->write_ops, parsable, sww, sizeof sww);
        iostat_fmt_wait(m->sync_wait_ns, m->sync_ops, parsable, ssw, sizeof ssw);
        printf("  %7s %7s %7s", srw, sww, ssw);
    }
    if (show_q)
        printf("  %5" PRIu32 " %5" PRIu32 " %5" PRIu32 " %5" PRIu32, m->act_r, m->act_w, m->que_r, m->que_w);
    putchar('\n');
}

static void iostat_print_header(int show_lat, int show_q)
{
    printf("%-22s %15s %15s %15s", "", "capacity", "operations", "bandwidth");
    if (show_lat)
        printf("  %23s", "latency (avg)");
    if (show_q)
        printf("  %23s", "queue");
    putchar('\n');
    printf("%-22s %7s %7s %7s %7s %7s %7s", "target", "alloc", "free", "read", "write", "read", "write");
    if (show_lat)
        printf("  %7s %7s %7s", "r_wait", "w_wait", "s_wait");
    if (show_q)
        printf("  %5s %5s %5s %5s", "act_r", "act_w", "que_r", "que_w");
    putchar('\n');
    printf("%-22s %7s %7s %7s %7s %7s %7s", "----------------------", "-------", "-------", "-------", "-------",
           "-------", "-------");
    if (show_lat)
        printf("  %7s %7s %7s", "-------", "-------", "-------");
    if (show_q)
        printf("  %5s %5s %5s %5s", "-----", "-----", "-----", "-----");
    putchar('\n');
}

static void iostat_json_metrics(const struct iostat_metrics *m, int is_delta, double dt)
{
    double div = is_delta && dt > 0.0 ? dt : 1.0;
    double rw_us = m->read_ops ? ((double)m->read_wait_ns / (double)m->read_ops) / 1000.0 : 0.0;
    double ww_us = m->write_ops ? ((double)m->write_wait_ns / (double)m->write_ops) / 1000.0 : 0.0;
    double sw_us = m->sync_ops ? ((double)m->sync_wait_ns / (double)m->sync_ops) / 1000.0 : 0.0;
    printf("\"alloc_bytes\":%" PRIu64 ",\"free_bytes\":%" PRIu64 ",\"read_ops\":%.2f,\"write_ops\":%.2f"
           ",\"sync_ops\":%.2f,\"read_bytes\":%.2f,\"write_bytes\":%.2f"
           ",\"read_wait_us\":%.2f,\"write_wait_us\":%.2f,\"sync_wait_us\":%.2f"
           ",\"active_reads\":%" PRIu32 ",\"active_writes\":%" PRIu32 ",\"queued_reads\":%" PRIu32
           ",\"queued_writes\":%" PRIu32,
           m->alloc, m->free, (double)m->read_ops / div, (double)m->write_ops / div, (double)m->sync_ops / div,
           (double)m->read_bytes / div, (double)m->write_bytes / div, rw_us, ww_us, sw_us, m->act_r, m->act_w,
           m->que_r, m->que_w);
}

static uint64_t iostat_mono_ns(void)
{
    struct timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return (uint64_t)ts.tv_sec * 1000000000ull + (uint64_t)ts.tv_nsec;
}

static const struct meta_member *iostat_find_member(const struct meta_state *m, uint32_t id)
{
    for (uint32_t i = 0; i < m->nmembers; i++)
        if (m->members[i].id == id)
            return &m->members[i];
    return NULL;
}

static const struct iostat_prev_ent *iostat_prev_find(const struct iostat_prev_ent *prev, size_t nprev, uint32_t node,
                                                      const uint8_t sid[16])
{
    for (size_t i = 0; i < nprev; i++)
        if (prev[i].node == node && memcmp(prev[i].store_id, sid, 16) == 0)
            return &prev[i];
    return NULL;
}

static int enc_iostat(struct cl_ctx *ctx, uint8_t *req, size_t cap, size_t *rlen)
{
    (void)req;
    (void)cap;
    (void)rlen;
    int argc = ctx->raw_argc;
    char **argv = ctx->raw_argv;
    const char *secret_file = NULL;
    int verbose = 0, show_lat = 0, show_q = 0, parsable = 0, json = 0;
    int have_node_filter = 0;
    uint32_t node_filter = 0;
    const char *pos[4] = {0};
    int npos = 0;

    for (int i = 2; i < argc; i++) {
        if (!strcmp(argv[i], "-h") || !strcmp(argv[i], "--help")) {
            fputs(help_iostat, stdout);
            return 0;
        } else if (!strcmp(argv[i], "--secret-file")) {
            if (i + 1 >= argc)
                return fputs(help_iostat, stderr), 2;
            secret_file = argv[++i];
        } else if (!strcmp(argv[i], "--verbose")) {
            verbose = 1;
        } else if (!strcmp(argv[i], "--latency")) {
            show_lat = 1;
        } else if (!strcmp(argv[i], "--queue")) {
            show_q = 1;
        } else if (!strcmp(argv[i], "--parsable")) {
            parsable = 1;
        } else if (!strcmp(argv[i], "--json")) {
            json = 1;
        } else if (!strcmp(argv[i], "--node")) {
            if (i + 1 >= argc)
                return fputs(help_iostat, stderr), 2;
            if (num("NODE", argv[++i], &node_filter) != 0)
                return 2;
            have_node_filter = 1;
        } else if (argv[i][0] == '-' && argv[i][1] != '-' && argv[i][1] != '\0') {
            for (const char *f = argv[i] + 1; *f; f++) {
                if (*f == 'v')
                    verbose = 1;
                else if (*f == 'l')
                    show_lat = 1;
                else if (*f == 'q')
                    show_q = 1;
                else if (*f == 'p')
                    parsable = 1;
                else {
                    fprintf(stderr, "tsdb cluster iostat: unknown option '-%c'\n", *f);
                    return 2;
                }
            }
        } else if (argv[i][0] == '-') {
            fprintf(stderr, "tsdb cluster iostat: unknown option '%s'\n", argv[i]);
            return 2;
        } else {
            if (npos >= 3)
                return fputs(help_iostat, stderr), 2;
            pos[npos++] = argv[i];
        }
    }

    if (npos < 1) {
        fputs(help_iostat, stderr);
        return 2;
    }
    if (!secret_file) {
        fprintf(stderr, "tsdb cluster iostat: --secret-file is required\n");
        return 2;
    }

    double interval_s = 0.0;
    int have_interval = 0;
    uint64_t count = 1;
    int infinite = 0;

    if (npos >= 2) {
        char *ep = NULL;
        errno = 0;
        interval_s = strtod(pos[1], &ep);
        if (errno != 0 || !ep || *ep != '\0' || !(interval_s > 0.0) || interval_s > 86400.0) {
            fprintf(stderr, "tsdb cluster iostat: invalid INTERVAL '%s' (must be > 0 and <= 86400)\n", pos[1]);
            return 2;
        }
        have_interval = 1;
        infinite = 1;
    }
    if (npos >= 3) {
        char *ep = NULL;
        errno = 0;
        unsigned long long cv = strtoull(pos[2], &ep, 10);
        if (errno != 0 || !ep || *ep != '\0' || cv == 0 || pos[2][0] == '-') {
            fprintf(stderr, "tsdb cluster iostat: invalid COUNT '%s' (must be >= 1)\n", pos[2]);
            return 2;
        }
        count = (uint64_t)cv;
        infinite = 0;
    }

    uint8_t secret[CLUSTER_SECRET_MAX];
    size_t slen = 0;
    char err[1024];
    if (cluster_read_secret(secret_file, secret, sizeof secret, &slen, err, sizeof err) != 0) {
        fprintf(stderr, "tsdb cluster iostat: %s\n", err);
        return 1;
    }

    char target[META_ADDR_MAX + 1];
    snprintf(target, sizeof target, "%s", pos[0]);

    struct sigaction sa, old_int, old_term;
    memset(&sa, 0, sizeof sa);
    sa.sa_handler = iostat_on_sig;
    g_iostat_stop = 0;
    sigaction(SIGINT, &sa, &old_int);
    sigaction(SIGTERM, &sa, &old_term);

    struct iostat_prev_ent *prev = NULL;
    size_t nprev = 0;
    uint64_t prev_ns = 0;
    int ret = 0;

    for (uint64_t sample = 0; (infinite || sample < count) && !g_iostat_stop; sample++) {
        if (sample > 0 && have_interval) {
            uint64_t target_ns = prev_ns + (uint64_t)(interval_s * 1e9);
            for (;;) {
                if (g_iostat_stop)
                    break;
                uint64_t now = iostat_mono_ns();
                if (now >= target_ns)
                    break;
                uint64_t rem = target_ns - now;
                struct timespec sl = {
                    .tv_sec = (time_t)(rem / 1000000000ull),
                    .tv_nsec = (long)(rem % 1000000000ull),
                };
                if (sl.tv_sec > 0 || sl.tv_nsec > 100000000L) {
                    sl.tv_sec = 0;
                    sl.tv_nsec = 100000000L;
                }
                nanosleep(&sl, NULL);
            }
            if (g_iostat_stop)
                break;
        }

        uint8_t *reply = NULL;
        size_t rlen_rep = 0;
        int rc = 0;
        int adm_rc = cluster_admin(target, secret, slen, CLUSTER_OP_STATUS, NULL, 0, 15000, &rc, &reply, &rlen_rep, err,
                                   sizeof err);
        if (adm_rc != 0) {
            if (g_iostat_stop)
                break;
            fprintf(stderr, "tsdb cluster iostat: %s\n", err);
            ret = 1;
            break;
        }
        if (rc != 0) {
            fprintf(stderr, "tsdb cluster iostat: %s\n", cluster_strerror(rc));
            free(reply);
            ret = 1;
            break;
        }
        struct cluster_status st;
        if (cluster_status_parse(reply, rlen_rep, &st) != 0) {
            fprintf(stderr, "tsdb cluster iostat: malformed status reply\n");
            free(reply);
            ret = 1;
            break;
        }
        struct meta_state m;
        meta_init(&m);
        int have_meta = (st.image && st.image_len > 0 && meta_snapshot_decode(&m, st.image, st.image_len) == META_OK);
        /* If we contacted a non-voter watcher and know the Raft leader, follow once to get cluster-wide heartbeats. */
        if (sample == 0 && st.mode == CLUSTER_MODE_WATCH && have_meta && st.leader != 0) {
            const struct meta_member *lm = iostat_find_member(&m, st.leader);
            if (lm && lm->peer[0] && strcmp(lm->peer, target) != 0) {
                snprintf(target, sizeof target, "%s", lm->peer);
                meta_free(&m);
                cluster_status_free(&st);
                free(reply);
                reply = NULL;
                rlen_rep = 0;
                adm_rc = cluster_admin(target, secret, slen, CLUSTER_OP_STATUS, NULL, 0, 15000, &rc, &reply, &rlen_rep,
                                       err, sizeof err);
                int prc = (adm_rc == 0 && rc == 0) ? cluster_status_parse(reply, rlen_rep, &st) : -1;
                if (adm_rc != 0 || rc != 0 || prc != 0) {
                    if (adm_rc == 0 && rc == 0 && prc != 0)
                        cluster_status_free(&st);
                    free(reply);
                    reply = NULL;
                    if (adm_rc != 0 && g_iostat_stop)
                        break;
                    fprintf(stderr, "tsdb cluster iostat: leader %s: %s\n", target,
                            adm_rc != 0 ? err : (rc != 0 ? cluster_strerror(rc) : "malformed status reply"));
                    ret = 1;
                    break;
                }
                meta_init(&m);
                have_meta = (st.image && st.image_len > 0 && meta_snapshot_decode(&m, st.image, st.image_len) == META_OK);
            }
        }

        uint64_t cur_ns = iostat_mono_ns();
        double dt = (sample > 0 && cur_ns > prev_ns) ? (double)(cur_ns - prev_ns) / 1e9 : 0.0;
        if (sample > 0 && dt < 0.001)
            dt = 0.001;
        int is_delta = sample > 0 ? 1 : 0;

        struct cl_disk_summary ds;
        collect_disks(&st, &m, have_meta, &ds);

        /* Compute per-disk metrics (cumulative on sample 0, interval delta on subsequent samples). */
        struct iostat_metrics *dm = ds.nitems ? calloc(ds.nitems, sizeof *dm) : NULL;
        struct iostat_prev_ent *next_prev = ds.nitems ? calloc(ds.nitems, sizeof *next_prev) : NULL;
        struct iostat_metrics cl_agg;
        memset(&cl_agg, 0, sizeof cl_agg);

        /* Collect unique sorted node IDs present in metadata or disk items. */
        uint32_t *nids = NULL;
        size_t nnids = 0, cap_nids = 0;
        if (have_meta) {
            for (uint32_t i = 0; i < m.nmembers; i++) {
                uint32_t id = m.members[i].id;
                if (have_node_filter && id != node_filter)
                    continue;
                if (m.members[i].ndisks == 0 && !(m.members[i].flags & META_MF_VOLUMES_OK))
                    continue;
                if (nnids == cap_nids) {
                    size_t nc = cap_nids ? cap_nids * 2 : 16;
                    uint32_t *nn = realloc(nids, nc * sizeof *nn);
                    if (!nn)
                        break;
                    nids = nn;
                    cap_nids = nc;
                }
                nids[nnids++] = id;
            }
        }
        for (size_t i = 0; i < ds.nitems; i++) {
            uint32_t id = ds.items[i].node;
            if (have_node_filter && id != node_filter)
                continue;
            int exists = 0;
            for (size_t j = 0; j < nnids; j++)
                if (nids[j] == id) {
                    exists = 1;
                    break;
                }
            if (!exists) {
                if (nnids == cap_nids) {
                    size_t nc = cap_nids ? cap_nids * 2 : 16;
                    uint32_t *nn = realloc(nids, nc * sizeof *nn);
                    if (!nn)
                        break;
                    nids = nn;
                    cap_nids = nc;
                }
                nids[nnids++] = id;
            }
        }
        for (size_t a = 1; a < nnids; a++) {
            uint32_t k = nids[a];
            size_t b = a;
            while (b > 0 && nids[b - 1] > k) {
                nids[b] = nids[b - 1];
                b--;
            }
            nids[b] = k;
        }

        for (size_t i = 0; i < ds.nitems; i++) {
            const struct cl_disk_item *it = &ds.items[i];
            if (next_prev) {
                next_prev[i].node = it->node;
                memcpy(next_prev[i].store_id, it->store_id, 16);
                next_prev[i].read_ops = it->read_ops;
                next_prev[i].write_ops = it->write_ops;
                next_prev[i].sync_ops = it->sync_ops;
                next_prev[i].read_bytes = it->read_bytes;
                next_prev[i].write_bytes = it->write_bytes;
                next_prev[i].read_wait_ns = it->read_wait_ns;
                next_prev[i].write_wait_ns = it->write_wait_ns;
                next_prev[i].sync_wait_ns = it->sync_wait_ns;
            }
            if (!dm)
                continue;
            uint64_t alloc = it->have_usage ? status_add_sat(it->young_bytes, it->chunk_bytes) : 0;
            uint64_t free_b = it->size_bytes > alloc ? it->size_bytes - alloc : 0;
            dm[i].alloc = alloc;
            dm[i].free = free_b;
            dm[i].act_r = it->active_reads;
            dm[i].act_w = it->active_writes;
            dm[i].que_r = it->queued_reads;
            dm[i].que_w = it->queued_writes;
            const struct iostat_prev_ent *p = is_delta ? iostat_prev_find(prev, nprev, it->node, it->store_id) : NULL;
            if (p) {
                dm[i].read_ops = iostat_delta64(it->read_ops, p->read_ops);
                dm[i].write_ops = iostat_delta64(it->write_ops, p->write_ops);
                dm[i].sync_ops = iostat_delta64(it->sync_ops, p->sync_ops);
                dm[i].read_bytes = iostat_delta64(it->read_bytes, p->read_bytes);
                dm[i].write_bytes = iostat_delta64(it->write_bytes, p->write_bytes);
                dm[i].read_wait_ns = iostat_delta64(it->read_wait_ns, p->read_wait_ns);
                dm[i].write_wait_ns = iostat_delta64(it->write_wait_ns, p->write_wait_ns);
                dm[i].sync_wait_ns = iostat_delta64(it->sync_wait_ns, p->sync_wait_ns);
            } else if (!is_delta) {
                dm[i].read_ops = it->read_ops;
                dm[i].write_ops = it->write_ops;
                dm[i].sync_ops = it->sync_ops;
                dm[i].read_bytes = it->read_bytes;
                dm[i].write_bytes = it->write_bytes;
                dm[i].read_wait_ns = it->read_wait_ns;
                dm[i].write_wait_ns = it->write_wait_ns;
                dm[i].sync_wait_ns = it->sync_wait_ns;
            }
            if (!have_node_filter || it->node == node_filter)
                iostat_metrics_add(&cl_agg, &dm[i]);
        }

        if (json) {
            printf("{\"sample\":%" PRIu64 ",\"mode\":\"%s\",\"interval_s\":%.3f,\"wall_ms\":%" PRIu64 ",\"cluster\":{",
                   sample, is_delta ? "interval" : "cumulative", is_delta ? dt : 0.0, st.wall_ms);
            iostat_json_metrics(&cl_agg, is_delta, dt);
            fputs("},\"nodes\":[", stdout);
            for (size_t ni = 0; ni < nnids; ni++) {
                uint32_t nid = nids[ni];
                const struct meta_member *mb = have_meta ? iostat_find_member(&m, nid) : NULL;
                const char *rname = mb ? (!(mb->flags & META_MF_VOLUMES_OK) ? "coordinator" : meta_role_name(mb->role))
                                       : "unknown";
                const char *sname = mb ? meta_member_state_name(mb->state) : "unknown";
                struct iostat_metrics nagg;
                memset(&nagg, 0, sizeof nagg);
                for (size_t i = 0; i < ds.nitems && dm; i++)
                    if (ds.items[i].node == nid)
                        iostat_metrics_add(&nagg, &dm[i]);
                printf("%s{\"id\":%" PRIu32 ",\"role\":\"%s\",\"state\":\"%s\",", ni ? "," : "", nid, rname, sname);
                iostat_json_metrics(&nagg, is_delta, dt);
                fputs(",\"disks\":[", stdout);
                int nd_out = 0;
                for (size_t i = 0; i < ds.nitems && dm; i++) {
                    const struct cl_disk_item *it = &ds.items[i];
                    if (it->node != nid)
                        continue;
                    char sid[33];
                    hex16(it->store_id, sid);
                    const char *ustr = (it->uses == (META_DISK_USE_LOG | META_DISK_USE_CHUNK))
                                           ? "log+chunk"
                                           : (it->uses & META_DISK_USE_CHUNK) ? "chunk" : "log";
                    printf("%s{\"store_id\":\"%s\",\"class\":\"%s\",\"uses\":\"%s\",\"state\":\"%s\","
                           "\"have_iostat\":%s,",
                           nd_out++ ? "," : "", sid, meta_disk_class_name(it->disk_class), ustr,
                           meta_store_state_name(it->state), it->have_iostat ? "true" : "false");
                    iostat_json_metrics(&dm[i], is_delta, dt);
                    putchar('}');
                }
                fputs("]}", stdout);
            }
            puts("]}");
        } else {
            if (sample > 0)
                putchar('\n');
            if (sample == 0 || verbose)
                iostat_print_header(show_lat, show_q);
            iostat_print_row(have_node_filter ? "selected" : "cluster", &cl_agg, is_delta, dt, show_lat, show_q,
                             parsable);
            for (size_t ni = 0; ni < nnids; ni++) {
                uint32_t nid = nids[ni];
                const struct meta_member *mb = have_meta ? iostat_find_member(&m, nid) : NULL;
                const char *rname = mb ? (!(mb->flags & META_MF_VOLUMES_OK) ? "coord" : meta_role_name(mb->role))
                                       : "node";
                struct iostat_metrics nagg;
                memset(&nagg, 0, sizeof nagg);
                for (size_t i = 0; i < ds.nitems && dm; i++)
                    if (ds.items[i].node == nid)
                        iostat_metrics_add(&nagg, &dm[i]);
                char nlbl[40];
                snprintf(nlbl, sizeof nlbl, "  node %" PRIu32 " (%s)", nid, rname);
                iostat_print_row(nlbl, &nagg, is_delta, dt, show_lat, show_q, parsable);
                if (verbose) {
                    int cls_idx[META_DISK_CLASS_LAST + 1] = {0};
                    for (size_t i = 0; i < ds.nitems && dm; i++) {
                        const struct cl_disk_item *it = &ds.items[i];
                        if (it->node != nid)
                            continue;
                        char sid[33];
                        hex16(it->store_id, sid);
                        int dc = it->disk_class <= META_DISK_CLASS_LAST ? it->disk_class : 0;
                        int idx = cls_idx[dc]++;
                        char dlbl[40];
                        snprintf(dlbl, sizeof dlbl, "    %s%d [%.8s]", meta_disk_class_name(it->disk_class), idx, sid);
                        iostat_print_row(dlbl, &dm[i], is_delta, dt, show_lat, show_q, parsable);
                    }
                }
            }
        }
        fflush(stdout);

        free(prev);
        prev = next_prev;
        nprev = next_prev ? ds.nitems : 0;
        prev_ns = cur_ns;

        free(nids);
        free(dm);
        disk_summary_free(&ds);
        meta_free(&m);
        cluster_status_free(&st);
        free(reply);
    }

    free(prev);
    sigaction(SIGINT, &old_int, NULL);
    sigaction(SIGTERM, &old_term, NULL);
    return ret;
}

/* ---- the verb table: longest word prefixes first (or matched by best nwords) ---- */

static const struct cl_verb cl_verbs[] = {
    {{"secret", NULL, NULL}, 1, 1, 1, CL_VF_LOCAL, 0, 0, NULL, enc_secret, NULL, help_secret},
    {{"create", NULL, NULL}, 1, 0, -1, CL_VF_LOCAL | CL_VF_RAW_ARGS, 0, 0, NULL, enc_create, NULL, help_create},
    {{"add", NULL, NULL}, 1, 0, -1, CL_VF_LOCAL | CL_VF_RAW_ARGS, 0, 0, NULL, enc_add, NULL, help_add},
    {{"list", NULL, NULL}, 1, 1, 1, 0, CLUSTER_OP_STATUS, 30000, parse_flag_list_get, enc_list, prt_list, help_list},
    {{"offline", NULL, NULL}, 1, 0, -1, CL_VF_LOCAL | CL_VF_RAW_ARGS, 0, 0, NULL, enc_offline, NULL, help_offline},
    {{"online", NULL, NULL}, 1, 0, -1, CL_VF_LOCAL | CL_VF_RAW_ARGS, 0, 0, NULL, enc_online, NULL, help_online},
    {{"replace", NULL, NULL}, 1, 0, -1, CL_VF_LOCAL | CL_VF_RAW_ARGS, 0, 0, NULL, enc_replace, NULL, help_replace},
    {{"get", NULL, NULL}, 1, 1, 48, 0, CLUSTER_OP_STATUS, 30000, parse_flag_list_get, enc_get, prt_get, help_get},
    {{"set", NULL, NULL}, 1, 2, 48, CL_VF_PRINT_ERR_BODY | CL_VF_SECRET_IN_ENCODE, CLUSTER_OP_SETTINGS, 30000,
     parse_flag_settings_set, enc_settings_set, prt_text_reply, help_set},
    {{"backup", "export", NULL}, 2, 0, -1, CL_VF_LOCAL | CL_VF_RAW_ARGS, 0, 0, NULL, enc_backup_export, NULL,
     help_backup_export},
    {{"backup", "status", NULL}, 2, 1, 1, CL_VF_PRINT_ERR_BODY, CLUSTER_OP_BACKUP_STATUS, 30000, NULL,
     enc_backup_peer, prt_backup_status, help_backup_status},
    {{"backup", "abort", NULL}, 2, 1, 1, CL_VF_PRINT_ERR_BODY, CLUSTER_OP_BACKUP_ABORT, 30000, NULL,
     enc_backup_peer, prt_text_reply, help_backup_abort},
    {{"backup", "list", NULL}, 2, 1, 1, CL_VF_LOCAL, 0, 0, parse_flag_backup_offline, enc_backup_list, NULL,
     help_backup_list},
    {{"backup", "verify", NULL}, 2, 1, 2, CL_VF_LOCAL, 0, 0, parse_flag_backup_offline, enc_backup_verify, NULL,
     help_backup_verify},
    {{"backup", "delete", NULL}, 2, 2, 2, CL_VF_LOCAL, 0, 0, parse_flag_backup_offline, enc_backup_delete, NULL,
     help_backup_delete},
    {{"backup", NULL, NULL}, 1, 1, 1, CL_VF_LOCAL, 0, 0, parse_flag_backup, enc_backup_run, NULL, help_backup},
    {{"user", NULL, NULL}, 1, 0, -1, CL_VF_LOCAL | CL_VF_RAW_ARGS, 0, 0, NULL, enc_user, NULL, help_user},
    {{"init", NULL, NULL}, 1, 1, 1, CL_VF_PRINT_ERR_BODY, CLUSTER_OP_INIT, 30000, parse_flag_init, enc_init, prt_init,
     help_init},
    {{"node", "add", NULL}, 2, 2, 2, 0, CLUSTER_OP_NODE_ADD, 30000, NULL, enc_node_add, prt_node_add, help_node_add},
    {{"node", "hold", NULL}, 2, 2, 2, CL_VF_PRINT_ERR_BODY, CLUSTER_OP_NODE_HOLD, 30000, parse_flag_node_hold,
     enc_node_hold, prt_text_reply, help_node_hold},
    {{"node", "out", NULL}, 2, 2, 2, CL_VF_PRINT_ERR_BODY, CLUSTER_OP_NODE_OUT, 30000, NULL, enc_node_single,
     prt_text_reply, help_node_out},
    {{"node", "drain", NULL}, 2, 2, 2, CL_VF_PRINT_ERR_BODY, CLUSTER_OP_NODE_DRAIN, 30000, parse_flag_node_drain,
     enc_node_single, prt_text_reply, help_node_drain},
    {{"node", "replace", NULL}, 2, 2, 3, CL_VF_PRINT_ERR_BODY, CLUSTER_OP_NODE_REPLACE, 30000, parse_flag_node_replace,
     enc_node_replace, prt_text_reply, help_node_replace},
    {{"node", "destroyed", NULL}, 2, 2, 2, CL_VF_PRINT_ERR_BODY, CLUSTER_OP_NODE_DESTROYED, 30000, NULL,
     enc_node_single, prt_text_reply, help_node_destroyed},
    {{"node", "prepare", NULL}, 2, 2, 2, CL_VF_PRINT_ERR_BODY | CL_VF_SECRET_IN_ENCODE, CLUSTER_OP_NODE_PREPARE, 30000,
     parse_flag_node_prepare, enc_node_prepare, prt_text_reply, help_node_prepare},
    {{"disk", "out", NULL}, 2, 3, 3, CL_VF_PRINT_ERR_BODY, CLUSTER_OP_DISK_OUT, 30000, NULL, enc_disk_op,
     prt_text_reply, help_disk_out},
    {{"disk", "replace", NULL}, 2, 3, 3, CL_VF_PRINT_ERR_BODY, CLUSTER_OP_DISK_REPLACE, 30000, parse_flag_disk_replace,
     enc_disk_replace,
     prt_text_reply, help_disk_replace},
    {{"disk", "class", NULL}, 2, 4, 4, CL_VF_PRINT_ERR_BODY, CLUSTER_OP_DISK_CLASS, 30000, NULL, enc_disk_class,
     prt_text_reply, help_disk_class},
    {{"volume", "gc", "resume"}, 3, 2, 2, CL_VF_PRINT_ERR_BODY | CL_VF_SECRET_IN_ENCODE, CLUSTER_OP_VOLUME_GC_RESUME,
     30000, NULL, enc_volume_gc_resume, prt_volume_gc_resume, help_volume_gc_resume},
    {{"volume", "salvage", NULL}, 2, 2, 2, CL_VF_PRINT_ERR_BODY | CL_VF_SECRET_IN_ENCODE, CLUSTER_OP_VOLUME_SALVAGE,
     120000, parse_flag_volume_salvage, enc_volume_salvage, prt_text_reply, help_volume_salvage},
    {{"volume", "add", NULL}, 2, 2, 2, CL_VF_PRINT_ERR_BODY, CLUSTER_OP_VOLUME_ADD, 30000, parse_flag_volume_add,
     enc_volume_add, prt_volume_add, help_volume_add},
    {{"volume", "force-leader", NULL}, 2, 3, 3, CL_VF_PRINT_ERR_BODY, CLUSTER_OP_VOLUME_FORCE, 30000, NULL,
     enc_vol_node, prt_text_reply, help_volume_force_leader},
    /* A transfer waits for the drain (transfer_wait_ms, up to 60 s), READY slack (1 s), and targeted promotion (2 s),
     * so 90 s covers the longest setting (30 s would be too short). */
    {{"volume", "transfer", NULL}, 2, 3, 3, CL_VF_PRINT_ERR_BODY, CLUSTER_OP_VOLUME_TRANSFER, 90000, NULL, enc_vol_node,
     prt_text_reply, help_volume_transfer},
    {{"volume", "move", NULL}, 2, 2, 3, CL_VF_PRINT_ERR_BODY, CLUSTER_OP_VOLUME_MOVE, 30000, parse_flag_volume_move,
     enc_volume_move, prt_text_reply, help_volume_move},
    {{"volume", "relocate", NULL}, 2, 3, 3, CL_VF_PRINT_ERR_BODY, CLUSTER_OP_VOLUME_RELOCATE, 30000, NULL,
     enc_volume_relocate, prt_text_reply,
     "Usage: tsdb cluster volume relocate PEER VOLUME EXPORT --secret-file FILE\n"
     "Update the NFS export record of shared-mode volume VOLUME.\n"},
    {{"volume", "ack-divergence", NULL}, 2, 2, 2, CL_VF_PRINT_ERR_BODY, CLUSTER_OP_VOLUME_ACK_DIVERGENCE, 30000, NULL,
     enc_volume_ack_div, prt_text_reply,
     "Usage: tsdb cluster volume ack-divergence PEER VOLUME --secret-file FILE\n"
     "Acknowledge and clear DIVERGED state on shared-mode volume VOLUME.\n"},
    {{"domain", "maint", NULL}, 2, 3, 3, CL_VF_PRINT_ERR_BODY, CLUSTER_OP_DOMAIN_STATE, 30000, NULL, enc_domain_maint,
     prt_text_reply,
     "Usage: tsdb cluster domain maint PEER DOMAIN on|off --secret-file FILE\n"
     "Toggle MAINTENANCE mode on shared-mode storage domain DOMAIN.\n"},
    {{"domain", "rolled-back", NULL}, 2, 2, 2, CL_VF_PRINT_ERR_BODY, CLUSTER_OP_DOMAIN_STATE, 30000, NULL,
     enc_domain_rolled_back, prt_text_reply,
     "Usage: tsdb cluster domain rolled-back PEER DOMAIN --secret-file FILE\n"
     "Mark shared-mode storage domain DOMAIN as rolled back (sets its volumes DIVERGED).\n"},
    {{"adopt", NULL, NULL}, 1, 2, 2, CL_VF_LOCAL | CL_VF_SECRET_IN_ENCODE, 0, 30000, parse_flag_volume_add, enc_adopt,
     NULL,
     "Usage: tsdb cluster adopt PEER ROOT [--candidates N] --secret-file FILE\n"
     "Adopt volumes listed in ROOT/VOLUMES into a shared-mode cluster.\n"},
    {{"volume", "redundancy", NULL}, 2, 2, 3, CL_VF_PRINT_ERR_BODY | CL_VF_SECRET_IN_ENCODE,
     CLUSTER_OP_VOLUME_REDUNDANCY, 30000, parse_flag_volume_redundancy, enc_volume_redundancy, prt_text_reply,
     help_volume_redundancy},
    {{"replica", "reset", NULL}, 2, 3, 3, CL_VF_PRINT_ERR_BODY, CLUSTER_OP_REPLICA_RESET, 30000, NULL, enc_vol_node,
     prt_text_reply, help_replica_reset},
    {{"status", "volumes", NULL}, 2, 1, 1, 0, CLUSTER_OP_STATUS, 30000, parse_flag_status, enc_status_volumes,
     prt_status, help_status_volumes},
    {{"status", "volume", NULL}, 2, 2, 2, 0, CLUSTER_OP_STATUS, 30000, parse_flag_status, enc_status_volume, prt_status,
     help_status_volume},
    {{"status", "disks", NULL}, 2, 1, 1, 0, CLUSTER_OP_STATUS, 30000, parse_flag_status, enc_status_disks, prt_status,
     help_status_disks},
    {{"iostat", NULL, NULL}, 1, 0, -1, CL_VF_LOCAL | CL_VF_RAW_ARGS, 0, 0, NULL, enc_iostat, NULL, help_iostat},
    {{"status", NULL, NULL}, 1, 1, 1, 0, CLUSTER_OP_STATUS, 30000, parse_flag_status_summary, enc_status_summary,
     prt_status, help_status},
    {{"settings", "show", NULL}, 2, 1, 1, 0, CLUSTER_OP_STATUS, 30000, parse_flag_status, enc_settings_show,
     prt_settings_show, help_settings_show},
    {{"settings", "set", NULL}, 2, 2, 48, CL_VF_PRINT_ERR_BODY | CL_VF_SECRET_IN_ENCODE, CLUSTER_OP_SETTINGS, 30000,
     parse_flag_settings_set, enc_settings_set, prt_text_reply, help_settings_set},
    {{"balance", NULL, NULL}, 1, 1, 1, CL_VF_PRINT_ERR_BODY, CLUSTER_OP_BALANCE, 30000, parse_flag_balance,
     enc_balance, prt_text_reply, help_balance},
    {{"upgrade", "check", NULL}, 2, 1, 1, CL_VF_PRINT_ERR_BODY, CLUSTER_OP_UPGRADE_STATUS, 30000,
     parse_flag_upgrade_check, enc_upgrade_check, prt_upgrade_check, help_upgrade_check},
    {{"upgrade", "status", NULL}, 2, 1, 1, CL_VF_PRINT_ERR_BODY, CLUSTER_OP_UPGRADE_STATUS, 30000,
     parse_flag_status, enc_upgrade_status, prt_upgrade_status, help_upgrade_status},
    {{"upgrade", "finish", NULL}, 2, 1, 1, CL_VF_PRINT_ERR_BODY, CLUSTER_OP_UPGRADE_FINISH, 30000,
     parse_flag_upgrade_finish, enc_upgrade_finish, prt_text_reply, help_upgrade_finish},
    {{"restore-data", NULL, NULL}, 1, 1, 1, CL_VF_PRINT_ERR_BODY, CLUSTER_OP_RESTORE, 120000, parse_flag_restore_data,
     enc_restore_data, prt_restore_data, help_restore_data},
};

static const size_t cl_nverbs = sizeof cl_verbs / sizeof cl_verbs[0];

static const struct cl_verb *find_verb_exact(int argc, char **argv, int start)
{
    const struct cl_verb *best = NULL;
    for (size_t i = 0; i < cl_nverbs; i++) {
        const struct cl_verb *v = &cl_verbs[i];
        if (start + v->nwords > argc)
            continue;
        int ok = 1;
        for (int w = 0; w < v->nwords; w++) {
            if (strcmp(argv[start + w], v->words[w]) != 0) {
                ok = 0;
                break;
            }
        }
        if (ok && (!best || v->nwords > best->nwords))
            best = v;
    }
    return best;
}

static int run_help(int argc, char **argv)
{
    if (argc <= 2) {
        fputs(cl_help, stdout);
        return 0;
    }
    /* Exact verb match (e.g., `help status`, `help status disks`, `help node hold`, `help volume gc resume`). */
    int want_words = argc - 2;
    for (size_t i = 0; i < cl_nverbs; i++) {
        const struct cl_verb *v = &cl_verbs[i];
        if (v->nwords != want_words)
            continue;
        int ok = 1;
        for (int w = 0; w < v->nwords; w++)
            if (strcmp(argv[2 + w], v->words[w]) != 0)
                ok = 0;
        if (ok) {
            fputs(v->help, stdout);
            return 0;
        }
    }
    /* Group prefix match (e.g., `help node`, `help volume`, `help replica`): print every verb in that group. */
    int printed = 0;
    for (size_t i = 0; i < cl_nverbs; i++) {
        const struct cl_verb *v = &cl_verbs[i];
        if (want_words < v->nwords) {
            int ok = 1;
            for (int w = 0; w < want_words; w++)
                if (strcmp(argv[2 + w], v->words[w]) != 0)
                    ok = 0;
            if (ok) {
                if (printed)
                    fputc('\n', stdout);
                fputs(v->help, stdout);
                printed = 1;
            }
        }
    }
    if (printed)
        return 0;
    fputs("tsdb cluster help: unknown verb '", stderr);
    for (int i = 2; i < argc; i++)
        fprintf(stderr, "%s%s", i > 2 ? " " : "", argv[i]);
    fputs("'\n\n", stderr);
    return cl_usage();
}

static int cluster_cli_run(int argc, char **argv)
{
    /* argv[0] is "cluster". No verb, or help: the commands, on stdout, success (asking is not a mistake). */
    if (argc == 1) {
        fputs(cl_help, stdout);
        return 0;
    }
    if (!strcmp(argv[1], "help") || !strcmp(argv[1], "--help") || !strcmp(argv[1], "-h")) {
        if (!strcmp(argv[1], "help"))
            return run_help(argc, argv);
        if (argc == 2) {
            fputs(cl_help, stdout);
            return 0;
        }
        return cl_usage();
    }

    struct cl_ctx ctx;
    memset(&ctx, 0, sizeof ctx);
    ctx.raw_argc = argc;
    ctx.raw_argv = argv;
    meta_settings_default(&ctx.init_s);
    ctx.init_mode = META_MODE_REPLICATED;

    /* Match the verb. For `status`, allow `--json` (or `--secret-file F`) to appear before the view name
     * (`status --json volumes PEER`, `status --json volume V PEER`, `status --json disks PEER`). */
    const struct cl_verb *v = NULL;
    int arg_start = 1;
    int skip_idx = -1;
    if (!strcmp(argv[1], "status")) {
        /* Scan past any leading flags before the first non-flag token to detect sub-views. */
        int scan = 2;
        while (scan < argc) {
            if (!strcmp(argv[scan], "--json") || !strcmp(argv[scan], "--tree") || !strcmp(argv[scan], "-t")) {
                scan++;
            } else if (!strcmp(argv[scan], "--secret-file") && scan + 1 < argc) {
                scan += 2;
            } else {
                break;
            }
        }
        if (scan < argc && (!strcmp(argv[scan], "volumes") || !strcmp(argv[scan], "volume") ||
                            !strcmp(argv[scan], "disks"))) {
            for (size_t k = 0; k < cl_nverbs; k++) {
                if (cl_verbs[k].nwords == 2 && !strcmp(cl_verbs[k].words[0], "status") &&
                    !strcmp(cl_verbs[k].words[1], argv[scan])) {
                    v = &cl_verbs[k];
                    arg_start = 2;
                    skip_idx = scan;
                    break;
                }
            }
        }
        if (!v) {
            v = find_verb_exact(argc, argv, 1);
            arg_start = 2;
        }
    } else if (!strcmp(argv[1], "settings")) {
        /* Allow `--json` (or `--secret-file F`) before `show` (`settings --json show PEER`). */
        int scan = 2;
        while (scan < argc) {
            if (!strcmp(argv[scan], "--json")) {
                scan++;
            } else if (!strcmp(argv[scan], "--secret-file") && scan + 1 < argc) {
                scan += 2;
            } else {
                break;
            }
        }
        if (scan < argc && (!strcmp(argv[scan], "show") || !strcmp(argv[scan], "set"))) {
            for (size_t k = 0; k < cl_nverbs; k++) {
                if (cl_verbs[k].nwords == 2 && !strcmp(cl_verbs[k].words[0], "settings") &&
                    !strcmp(cl_verbs[k].words[1], argv[scan])) {
                    v = &cl_verbs[k];
                    arg_start = 2;
                    skip_idx = scan;
                    break;
                }
            }
        }
    } else {
        v = find_verb_exact(argc, argv, 1);
        if (v)
            arg_start = 1 + v->nwords;
    }

    if (!v)
        return cl_usage();

    ctx.verb = v;
    ctx.op = v->op;

    if (v->flags & CL_VF_RAW_ARGS)
        return v->encode(&ctx, NULL, 0, NULL);

    /* Parse flags and positional arguments in one pass after the matched verb words. */
    for (int i = arg_start; i < argc; i++) {
        if (i == skip_idx)
            continue;
        if ((!(v->flags & CL_VF_LOCAL) || (v->flags & CL_VF_SECRET_IN_ENCODE)) && !strcmp(argv[i], "--secret-file")) {
            if (i + 1 >= argc)
                return cl_usage();
            ctx.secret_file = argv[++i];
            continue;
        }
        if (v->parse_flag) {
            int pr = v->parse_flag(&ctx, argc, argv, &i);
            if (pr < 0)
                return 2;
            if (pr > 0)
                continue;
        }
        if (strncmp(argv[i], "--", 2) == 0)
            return cl_usage();
        if (ctx.npos >= (int)(sizeof ctx.pos / sizeof ctx.pos[0]))
            return cl_usage();
        ctx.pos[ctx.npos++] = argv[i];
    }

    if (ctx.npos < v->min_args || (v->max_args >= 0 && ctx.npos > v->max_args))
        return cl_usage();

    if (v->flags & CL_VF_LOCAL) {
        if (v->flags & CL_VF_SECRET_IN_ENCODE) {
            if (!ctx.secret_file) {
                fprintf(stderr, "tsdb cluster: --secret-file is required (the cluster's secret, as tsdbd's "
                                "--cluster-secret-file)\n");
                return 2;
            }
            char serr[1024];
            if (cluster_read_secret(ctx.secret_file, ctx.secret, sizeof ctx.secret, &ctx.slen, serr, sizeof serr) !=
                0) {
                fprintf(stderr, "tsdb cluster: %s\n", serr);
                return 1;
            }
        }
        return v->encode(&ctx, NULL, 0, NULL);
    }

    if (!ctx.secret_file) {
        fprintf(stderr, "tsdb cluster: --secret-file is required (the cluster's secret, as tsdbd's "
                        "--cluster-secret-file)\n");
        return 2;
    }

    char err[1024];
    uint8_t req[512];
    size_t rl = 0;
    if (v->flags & CL_VF_SECRET_IN_ENCODE) {
        if (cluster_read_secret(ctx.secret_file, ctx.secret, sizeof ctx.secret, &ctx.slen, err, sizeof err) != 0) {
            fprintf(stderr, "tsdb cluster: %s\n", err);
            return 1;
        }
    }
    int erc = v->encode(&ctx, req, sizeof req, &rl);
    if (erc != 0)
        return erc;
    if (!(v->flags & CL_VF_SECRET_IN_ENCODE)) {
        if (cluster_read_secret(ctx.secret_file, ctx.secret, sizeof ctx.secret, &ctx.slen, err, sizeof err) != 0) {
            fprintf(stderr, "tsdb cluster: %s\n", err);
            return 1;
        }
    }

    snprintf(ctx.target, sizeof ctx.target, "%s", ctx.peer);
    int wait_ms = v->timeout_ms ? v->timeout_ms : 30000;
    for (int hop = 0;; hop++) {
        int rc = 0;
        uint8_t *reply = NULL;
        size_t len = 0;
        int adm_rc = cluster_admin(ctx.target, ctx.secret, ctx.slen, ctx.op, req, rl, wait_ms, &rc, &reply, &len, err,
                                   sizeof err);
        if (adm_rc != 0) {
            fprintf(stderr, "tsdb cluster: %s\n", err);
            return adm_rc == -2 ? 2 : 1;
        }
        if (rc == CLUSTER_ERR_NOTLEADER && hop == 0 && len > 0 && len < sizeof ctx.target) {
            memcpy(ctx.target, reply, len); /* follow to the leader once */
            ctx.target[len] = '\0';
            free(reply);
            continue;
        }
        if (rc != 0) {
            if ((v->flags & CL_VF_PRINT_ERR_BODY) && len) {
                if (v->nwords >= 2)
                    fprintf(stderr, "tsdb cluster %s %s: %.*s\n", v->words[0], v->words[1], (int)len,
                            (const char *)reply);
                else
                    fprintf(stderr, "tsdb cluster %s: %.*s\n", v->words[0], (int)len, (const char *)reply);
            }
            fprintf(stderr, "tsdb cluster %s: %s\n", v->words[0], cluster_strerror(rc));
            free(reply);
            return 1;
        }
        int prc = v->print(&ctx, reply, len);
        free(reply);
        return prc;
    }
}

int cluster_cli(int argc, char **argv)
{
    /* Extract optional --peer-tls-* flags (from command line or tsdb.properties cluster.peer.tls.*) so every
     * `tsdb cluster` subcommand — including `tsdb cluster user ...` — uses mTLS transparently via cluster_admin(). */
    const char *ptls_cert = NULL, *ptls_key = NULL, *ptls_ca = NULL;
    int ptls_min = TSDB_TLS_MIN_1_2, ptls_have_min = 0;
    char **nargv = calloc((size_t)argc + 2, sizeof *nargv);
    if (!nargv) {
        fprintf(stderr, "tsdb cluster: out of memory\n");
        return 1;
    }
    int nargc = 0, stop = 0;
    if (argc > 0)
        nargv[nargc++] = argv[0];
    for (int i = 1; i < argc; i++) {
        const char *a = argv[i];
        if (stop) {
            nargv[nargc++] = argv[i];
            continue;
        }
        if (strcmp(a, "--") == 0) {
            stop = 1;
            nargv[nargc++] = argv[i];
            continue;
        }
        if (strcmp(a, "--peer-tls-cert") == 0) {
            if (i + 1 >= argc || !argv[i + 1][0]) {
                fprintf(stderr, "tsdb cluster: --peer-tls-cert requires a file path\n");
                free(nargv);
                return 2;
            }
            ptls_cert = argv[++i];
        } else if (strncmp(a, "--peer-tls-cert=", 16) == 0) {
            if (!a[16]) {
                fprintf(stderr, "tsdb cluster: --peer-tls-cert requires a file path\n");
                free(nargv);
                return 2;
            }
            ptls_cert = a + 16;
        } else if (strcmp(a, "--peer-tls-key") == 0) {
            if (i + 1 >= argc || !argv[i + 1][0]) {
                fprintf(stderr, "tsdb cluster: --peer-tls-key requires a file path\n");
                free(nargv);
                return 2;
            }
            ptls_key = argv[++i];
        } else if (strncmp(a, "--peer-tls-key=", 15) == 0) {
            if (!a[15]) {
                fprintf(stderr, "tsdb cluster: --peer-tls-key requires a file path\n");
                free(nargv);
                return 2;
            }
            ptls_key = a + 15;
        } else if (strcmp(a, "--peer-tls-ca") == 0) {
            if (i + 1 >= argc || !argv[i + 1][0]) {
                fprintf(stderr, "tsdb cluster: --peer-tls-ca requires a file path\n");
                free(nargv);
                return 2;
            }
            ptls_ca = argv[++i];
        } else if (strncmp(a, "--peer-tls-ca=", 14) == 0) {
            if (!a[14]) {
                fprintf(stderr, "tsdb cluster: --peer-tls-ca requires a file path\n");
                free(nargv);
                return 2;
            }
            ptls_ca = a + 14;
        } else if (strcmp(a, "--peer-tls-min-version") == 0 || strncmp(a, "--peer-tls-min-version=", 23) == 0) {
            const char *v = a[22] == '=' ? a + 23 : (i + 1 < argc ? argv[++i] : NULL);
            if (!v || (strcmp(v, "1.2") != 0 && strcmp(v, "1.3") != 0)) {
                fprintf(stderr, "tsdb cluster: --peer-tls-min-version must be 1.2 or 1.3\n");
                free(nargv);
                return 2;
            }
            ptls_min = strcmp(v, "1.3") == 0 ? TSDB_TLS_MIN_1_3 : TSDB_TLS_MIN_1_2;
            ptls_have_min = 1;
        } else if (strncmp(a, "--peer-tls", 10) == 0) {
            fprintf(stderr, "tsdb cluster: unrecognized peer TLS option: %s\n", a);
            free(nargv);
            return 2;
        } else {
            nargv[nargc++] = argv[i];
        }
    }
    nargv[nargc] = NULL;
    int is_local = nargc < 2 || !strcmp(nargv[1], "help") || !strcmp(nargv[1], "--help") || !strcmp(nargv[1], "-h") ||
                   !strcmp(nargv[1], "secret") ||
                   (!strcmp(nargv[1], "backup") && nargc >= 3 &&
                    (!strcmp(nargv[2], "verify") || !strcmp(nargv[2], "list") || !strcmp(nargv[2], "export")));
    tsdb_tls_ctx *ptls = NULL;
    if (!is_local && (ptls_cert || ptls_key || ptls_ca || ptls_have_min)) {
        if (!ptls_cert || !ptls_key || !ptls_ca) {
            fprintf(stderr, "tsdb cluster: peer TLS requires --peer-tls-cert, --peer-tls-key, and --peer-tls-ca together\n");
            free(nargv);
            return 2;
        }
        char terr[512];
        tsdb_tls_client_config pcfg = {
            .ca = ptls_ca,
            .cert = ptls_cert,
            .key = ptls_key,
            .min_version = ptls_min,
        };
        ptls = tsdb_tls_client_ctx_new(&pcfg, terr, sizeof terr);
        if (!ptls) {
            fprintf(stderr, "tsdb cluster: %s\n", terr);
            free(nargv);
            return 1;
        }
        cluster_set_admin_tls(ptls);
    }
    int rc = cluster_cli_run(nargc, nargv);
    if (ptls) {
        cluster_set_admin_tls(NULL);
        tsdb_tls_ctx_free(ptls);
    }
    free(nargv);
    return rc;
}
