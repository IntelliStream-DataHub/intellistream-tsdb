/* SPDX-License-Identifier: AGPL-3.0-only */
/*
 * The configuration keys of tsdbd (docs/config.md): one row per command-line option of tsdbd, in the order of the
 * groups of the file. This is the only place a key is named; tsdbd's option parser, `tsdbd --config-keys` (the
 * Markdown table that docs/config.md holds) and tests/test_config.sh (every option of tsdbd.c has a row, and the
 * document says what this table says) all read it. A row without a key is an option the file cannot take, and says
 * why.
 */
#ifndef TSDBD_KEYS_H
#define TSDBD_KEYS_H

#include "../tools/cfg.h"

#define CK_NONE (const char *)0
#define CK_S(key, opt, dflt, doc) {key, opt, CFG_STR, 0, NULL, dflt, doc}
#define CK_I(key, opt, dflt, doc) {key, opt, CFG_INT, 0, NULL, dflt, doc}
#define CK_B(key, opt, dflt, doc) {key, opt, CFG_BOOL, 0, NULL, dflt, doc}
#define CK_N(key, opt, dflt, doc) {key, opt, CFG_BOOL, 1, NULL, dflt, doc} /* the option is --no-X, given when false */
#define CK_E(key, opt, words, dflt, doc) {key, opt, CFG_ENUM, 0, words, dflt, doc}
#define CK_D(key, opt, unit, dflt, doc) {key, opt, CFG_DUR, 0, unit, dflt, doc}
#define CK_Z(key, opt, unit, dflt, doc) {key, opt, CFG_SIZE, 0, unit, dflt, doc}
#define CK_L(key, opt, dflt, doc) {key, opt, CFG_LIST, 0, NULL, dflt, doc}
#define CK_X(key, doc) {key, NULL, CFG_RESERVED, 0, NULL, "", doc} /* a key of a design that is not built */

static const struct cfg_key tsdbd_keys[] = {
    /* storage */
    CK_S("storage.dir", "dir", "",
         "The database directory (required, unless this is a witness or a cluster node with storage.disks; in cluster "
         "mode it is also treated as a disk using its DISK metadata without /sys detection)."),
    CK_N("storage.fsync", "no-fsync", "true",
       "false turns fsync off: a power loss then looks like damage and fails the next open. For tests and "
       "benchmarks only."),
    CK_B("storage.read.only", "read-only", "false", "Serve queries only, from a database another server writes."),
    CK_B("storage.follow", "follow", "false",
       "Follow a database that another writer on shared storage updates (read-only; see docs/ha.md)."),
    CK_D("storage.refresh", "refresh-ms", "ms", "100ms", "How often a follower looks for new parts."),
    CK_B("storage.verify.checksums", "verify-checksums", "false",
       "Check the hash of every data block read. Turn it on unless the file system checks its data itself (ZFS)."),
    CK_B("storage.pin.index", "pin-index", "false", "Keep the granule index of every part in memory."),
    CK_D("storage.partition", "partition-ms", "ms", "1d", "Length of a base partition. Used only when the database is created."),
    CK_I("storage.partition.classes", "partition-classes", "1",
       "1: series of different rates go to partitions of 1, 7, 28 or 364 days; 0: all to base partitions. Used only "
       "when the database is created."),
    CK_I("storage.granule.rows", "granule-rows", "8192", "Rows per granule. Used only when the database is created."),
    CK_L("storage.disks", "disk", "",
         "The disks of a cluster node, PATH[:CLASS] each (nvme, ssd or hdd; comma-separated; each initialised with "
         "tsdb disk init; ':' in the final path component separates :CLASS)."),
    CK_L("storage.tiers", "tier", "",
         "The stores of the single-server tier, PATH[:CLASS] each: checked against TIERS at start (never adds a "
         "store; a mismatch refuses to start)."),
    CK_Z("storage.tier.cache", "tier-cache-mb", "MB", "",
         "Memory of the single-server tier's decoded granule cache. Default: a tenth of the RAM."),
    /* server */
    CK_S("server.listen", "listen", "127.0.0.1",
         "The address clients connect to. Without TLS configured, bind to a trusted interface only."),
    CK_I("server.port", "port", "7070", "The client port; 0 lets the kernel choose (see server.port.file)."),
    CK_S("server.port.file", "port-file", "",
       "A file that tsdbd writes, once it serves, with \"PORT PID\" (and the metrics port), for a launcher to read."),
    CK_I("server.workers", "workers", "", "Worker threads. Default: the number of CPUs."),
    CK_I("server.max.connections", "max-connections", "10000", "Most client connections (also bounded by the descriptor limit)."),
    CK_E("server.io", "io", "auto|uring|epoll", "auto", "The event loop: io_uring, or epoll where io_uring is disabled."),
    CK_D("server.send.timeout", "send-timeout", "s", "60s", "Close a connection whose reader takes no reply for this long."),
    CK_D("server.frame.timeout", "frame-timeout", "s", "60s", "Close a connection that stops in the middle of a request."),
    CK_Z("server.max.request.memory", "max-request-memory", "MB", "",
       "Memory all requests in flight may hold. Default: an eighth of the RAM, at least 1G."),
    /* tls */
    CK_S("tls.cert", "tls-cert", "",
         "Server certificate chain PEM file. Enables TLS on server.port (requires tls.key)."),
    CK_S("tls.key", "tls-key", "", "Server private key PEM file (requires tls.cert)."),
    CK_S("tls.ca", "tls-ca", "",
         "CA bundle PEM file for verifying client certificates (mTLS; required when tls.client.auth is optional or require)."),
    CK_E("tls.client.auth", "tls-client-auth", "none|optional|require", "none",
         "Client certificate verification mode on TLS connections: none, optional, or require (strict mTLS)."),
    CK_L("tls.sni", "tls-sni", "",
         "Additional SNI certificates as HOST=CERT:KEY entries (exact host or *.suffix wildcard; comma-separated)."),
    CK_E("tls.min.version", "tls-min-version", "1.2|1.3", "1.2",
         "Minimum TLS protocol version on the client port: 1.2 or 1.3."),
    /* auth */
    CK_N("auth.enabled", "no-auth", "true",
       "false: no login, every client may read and write every series, the user admin operations are refused. A "
       "trusted network only."),
    CK_D("auth.login.timeout", "login-timeout", "s", "10s", "Close a connection that has not logged in within this time."),
    /* wal */
    CK_D("wal.sync", "wal-sync-ms", "ms", "0",
       "0: every write returns after its own fsync (shared by concurrent writers); a time: sync that often and bound "
       "the loss of a power cut to it; -1: no WAL."),
    CK_I("wal.max.batch.rows", "wal-max-batch-rows", "65536", "Most rows of one insert that go through the WAL."),
    /* merge and flush */
    CK_D("merge.idle", "merge-idle-s", "s", "300s",
       "Merge a partition completely once it has had no new rows for this long; -1 never."),
    CK_D("flush.interval", "flush-interval-ms", "ms", "5s", "How long rows stay in memory before they are flushed to a part."),
    CK_I("flush.buffer.rows", "buffer-rows", "1048576",
       "Memtable rows per volume before it is flushed to a part; at most 16777216."),
    CK_I("insert.zstd.level", "insert-zstd-level", "0",
       "The zstd level of parts that inserts and flushes write; 0 none, -1 the level merges use."),
    /* query */
    CK_I("query.threads", "query-threads", "", "Threads one tsdbd uses for queries. Default: the number of CPUs."),
    CK_I("query.request.threads", "request-threads", "", "Most threads one request may use. Default: all of them."),
    CK_I("feed.streams", "feed-streams", "64", "Most change feed streams served at once; each keeps a worker thread."),
    CK_I("query.multi.max.rows", "multi-max-rows", "268435456", "Most rows one QUERY_MULTI answer may carry."),
    CK_I("query.lttb.max.threshold", "lttb-max-threshold", "16777216", "Most points an LTTB query may ask for."),
    /* metrics */
    CK_S("metrics.port", "metrics-port", "", "The Prometheus port (a number, or auto for one the kernel chooses). Off by default."),
    CK_S("metrics.bind", "metrics-bind", "",
         "The address of the metrics port. Default: server.listen, or 127.0.0.1 when metrics.ui is true."),
    CK_B("metrics.ui", "metrics-ui", "false",
         "Serve the single-page cluster and disk health monitoring UI on the metrics port (/ and /api/cluster). "
         "Cluster gateway or coordinator nodes only (--cluster with compute or coordinator in --role, or --witness); "
         "requires --metrics-port. Defaults metrics.bind to 127.0.0.1 when unset."),
    CK_S("metrics.tls.cert", "metrics-tls-cert", "",
         "Server certificate chain PEM file for HTTPS on metrics.port (requires metrics.tls.key and metrics.port)."),
    CK_S("metrics.tls.key", "metrics-tls-key", "", "Server private key PEM file for HTTPS on metrics.port."),
    CK_S("metrics.tls.ca", "metrics-tls-ca", "",
         "CA bundle PEM file for verifying client certificates (mTLS) on metrics.port."),
    CK_E("metrics.tls.client.auth", "metrics-tls-client-auth", "none|optional|require", "none",
         "Client certificate verification mode on metrics.port TLS connections: none, optional, or require."),
    CK_E("metrics.tls.min.version", "metrics-tls-min-version", "1.2|1.3", "1.2",
         "Minimum TLS protocol version on metrics.port: 1.2 or 1.3."),
    /* stats and the latest table */
    CK_N("stats.enabled", "no-stats", "true", "false turns the statistics (docs/design-stats.md) off."),
    CK_S("tenants.file", "tenants", "",
       "The tenant list (docs/design-stats.md, section 2.1). Default: the prefix: grants that tenant admins hold admin on."),
    CK_D("tenants.settle", "tenants-settle", "s", "30s", "How long a changed tenant list takes to settle before it applies."),
    CK_Z("latest.cache", "latest-cache", "B", "", "Memory of the latest-value table. Default: a sixteenth of the RAM."),
    /* health */
    CK_L("health.domains", "health-domain", "",
       "Path prefixes of storage that can fail alone (an NFS mount each): a volume under one answers UNAVAILABLE "
       "while its storage is down and the others go on. A comma-separated list."),
    /* cluster */
    CK_B("cluster.enabled", "cluster", "false", "Join a cluster (needs cluster.secret.file and cluster.state.dir)."),
    CK_I("cluster.peer.port", "peer-port", "", "The port of the other members. Default: server.port + 1."),
    CK_S("cluster.peer.listen", "peer-listen", "", "The address of the peer port. Default: server.listen."),
    CK_S("cluster.advertise", "advertise", "", "The host name other members and clients use for this one."),
    CK_S("cluster.peer.advertise", "peer-advertise", "", "The peer address (host:port) put in the metadata instead of the "
         "advertised host and the real peer port, for a proxy or NAT in front of the peer port."),
    CK_S("cluster.rack", "rack", "", "The failure domain of this node (a rack name)."),
    CK_S("cluster.secret.file", "cluster-secret-file", "", "The file with the cluster's shared secret (mode 600)."),
    CK_S("cluster.state.dir", "state-dir", "", "Where the metadata group keeps its state (a local disk, never storage.dir)."),
    CK_S("cluster.power.feed", "power-feed", "", "The power feed of this node, a failure domain."),
    CK_S("cluster.bmc", "bmc", "", "The address of this node's BMC, for fencing."),
    CK_B("cluster.witness", "witness", "false",
         "Alias for cluster.role = coordinator: a member that only votes in metadata Raft (no volumes, no client port)."),
    CK_E("cluster.read.barrier", "read-barrier", "on|off", "on", "Whether reads wait for the leader's confirmation."),
    CK_E("cluster.peer.check", "peer-check", "none|header|full", "none",
         "The check on every frame of the data links between members: none (the payloads' own checksums and the "
         "receivers' bounds checks), header (8 bytes over each frame's header and its payload's first 256 bytes) or "
         "full (16 bytes over every byte). A link runs at the stronger of its two ends' levels."),
    CK_E("cluster.peer.rdma", "peer-rdma", "off|auto|on", "auto",
         "Upgrade data links between members to RDMA verbs (docs/design-rdma.md): off (TCP only), auto (upgrade where "
         "both ends can, else TCP), or on (a data link that cannot upgrade ends, and tsdbd refuses to start without an "
         "RDMA pool)."),
    CK_L("cluster.peer.rdma.device", "peer-rdma-device", "",
         "RDMA device and port (NAME[:PORT], comma-separated list for multiple fabrics). Default: the first active "
         "InfiniBand port (RoCE and iWARP ports are used only when named)."),
    CK_L("cluster.peer.rdma.kinds", "peer-rdma-kinds", "log,bulk,fwd,fwdq,snap,chunk,chunkb,chunkr",
         "Data link kinds that upgrade to RDMA (comma-separated; the metadata link always stays TCP)."),
    CK_Z("cluster.peer.rdma.pool_mb", "peer-rdma-pool-mb", "MB", "64",
         "Registered memory per tsdbd and RDMA device, shared by its peerlinks (default 64 MiB: 32 KiB slots, up to "
         "1 MiB per link, less when a larger cluster needs more links: up to 17 servers fit; pools under 16 MiB use "
         "compact slots automatically; needs LimitMEMLOCK above this plus QP and io_uring rings)."),
    CK_L("cluster.peer.rdma.sl", "peer-rdma-sl", "0",
         "InfiniBand service level (0 to 15) of RDMA queue pairs: one number for every kind, or KIND=SL entries "
         "(log=1,bulk=2,snap=2)."),
    CK_D("cluster.peer.rdma.retry_s", "peer-rdma-retry-s", "s", "600s",
         "How long a data link that settled on TCP after a transient RDMA failure waits before offering RDMA again on "
         "the live link (0 disables re-offers)."),
    CK_I("cluster.peer.rdma.poll_us", "peer-rdma-poll-us", "0",
         "Microseconds to busy-poll an RDMA completion queue before sleeping on completion events (0 to 10000)."),
    CK_B("cluster.peer.rdma.cm", "peer-rdma-cm", "false",
         "Use rdma_cm (Option C, dynamically loading librdmacm) to establish RDMA connections instead of exchanging QP "
         "numbers over TCP; required for iWARP and optional on InfiniBand/RoCE."),
    CK_B("cluster.peer.allow_ipoib", "peer-allow-ipoib", "false",
         "true lets the TCP peer address bind or dial through an IPoIB interface (ARPHRD_INFINIBAND); off by default "
         "so no TCP runs over IPoIB."),
    CK_S("cluster.peer.tls.cert", "peer-tls-cert", "",
         "Certificate chain PEM file for mTLS on the cluster peer port (requires cluster.peer.tls.key and cluster.peer.tls.ca)."),
    CK_S("cluster.peer.tls.key", "peer-tls-key", "",
         "Private key PEM file for mTLS on the cluster peer port."),
    CK_S("cluster.peer.tls.ca", "peer-tls-ca", "",
         "CA bundle PEM file for verifying peer certificates on the cluster peer port."),
    CK_E("cluster.peer.tls.min.version", "peer-tls-min-version", "1.2|1.3", "1.2",
         "Minimum TLS protocol version on the cluster peer port: 1.2 or 1.3."),
    CK_E("client.rdma.mode", "client-rdma", "off|auto|on", "off",
         "Allow client connections to upgrade from TCP to RDMA verbs after HELLO/login: off (TCP only), auto "
         "(enable when an RDMA pool opens, else TCP), or on (refuse to start without a client RDMA pool)."),
    CK_L("client.rdma.device", "client-rdma-device", "",
         "RDMA device and port for client connections (NAME[:PORT], comma-separated). Default: first active "
         "InfiniBand port."),
    CK_Z("client.rdma.pool_mb", "client-rdma-pool-mb", "MB", "256",
         "Registered RDMA pool memory per device for client connections (default 256 MiB; needs LimitMEMLOCK)."),
    CK_I("client.rdma.poll_us", "client-rdma-poll-us", "50",
         "Microseconds to adaptively busy-poll active client RDMA completion queues after an event before arming "
         "interrupts and sleeping (0 disables; 0 to 10000)."),
    CK_E("cluster.forward", "forward", "on|off", "on",
         "Whether a request for a volume another member leads is forwarded there (on) or answered MOVED to it (off)."),
    CK_D("cluster.fwd.wait", "fwd-wait-ms", "ms", "2s",
         "How long a request for a volume another member leads may wait to be sent there (forwarded) before it is "
         "answered UNAVAILABLE (definite: nothing reached the leader)."),
    CK_D("cluster.fwd.max.age", "fwd-max-age-ms", "ms", "1s",
         "A request older than this since it was read is never forwarded, and its leader refuses it (UNAVAILABLE). "
         "At most 2 s: clients resend no earlier than 3 s after sending."),
    CK_D("cluster.fwd.reply", "fwd-reply-ms", "ms", "30s",
         "How long a forwarded request may wait for its leader's reply before the client's connection is closed "
         "without an answer (its outcome is unknown). 0: no limit (a dead link still ends it)."),
    CK_I("cluster.fwd.workers", "fwd-workers", "4",
         "Worker threads reserved for requests other members forward here (more start while all of them wait)."),
    CK_L("cluster.role", "role", "",
         "Required in cluster mode (unless cluster.witness is true): comma- or +-separated list of compute (client "
         "gateway and log replicas), storage (chunk stores), and coordinator (metadata Raft voter); alias both = "
         "compute,storage,coordinator. coordinator alone holds no volumes or client port."),
    CK_B("cluster.allow.shared.device", "allow-shared-device", "false",
         "Allow a disk on the same file system as /, cluster.state.dir or another disk (for test harnesses and "
         "one-disk development hosts; health warns while set)."),
    CK_I("cluster.adopt", "adopt", "0",
         "Adopt disks belonging to replaced member id OLD after tsdb cluster node replace OLD NEW commits (0: off)."),
    CK_I("cluster.chunk.rate", "chunk-rate-mb-s", "0",
         "MB/s of chunk puts to other members, all links together (0: unlimited): a cap of its own, apart from replication's."),
    /* the erasure-coded tier */
    CK_D("ec.settle.grace", "ec-settle-grace-s", "s", "1h",
         "How long after a partition's end it is erasure-coded (settled)."),
    CK_D("ec.settle.keep", "ec-settle-keep-s", "s", "1d", "How long the parts a settle replaced are kept."),
    CK_D("ec.settle.force", "ec-settle-force-s", "s", "1h",
         "How long a settle waits for the partition's rows in memory to be flushed before it flushes them."),
    CK_D("ec.settle.wait.max", "ec-settle-wait-max-s", "s", "2h",
         "How long a settle waits for every member of its stripe to be up before it settles without one."),
    CK_I("ec.settle.workers", "ec-settle-workers", "4",
         "Concurrent background settle worker threads per tier (1 to 32)."),
    CK_Z("ec.cache", "ec-cache-mb", "MB", "", "Memory of the cache of decoded erasure-coded data. Default: a tenth of the RAM."),
    /* options without a key */
    CK_S(CK_NONE, "version", "", "Prints the version and exits."),
    CK_S(CK_NONE, "compat", "", "Prints the compatibility triple, level and build id and exits."),
    CK_S(CK_NONE, "config", "", "Names the file itself."),
    CK_S(CK_NONE, "no-config", "", "Reads no file, not even /etc/tsdb/tsdbd.properties."),
    CK_S(CK_NONE, "check-config", "", "Checks the file and the command line, prints the effective settings and exits."),
    CK_S(CK_NONE, "config-keys", "", "Prints the table of keys (Markdown) and exits."),
    CK_S(CK_NONE, "exit-with-parent", "",
       "Test harnesses only: stop when the parent process goes away. A file must not make a server depend on it."),
};
#define TSDBD_NKEYS (sizeof tsdbd_keys / sizeof tsdbd_keys[0])

#endif
