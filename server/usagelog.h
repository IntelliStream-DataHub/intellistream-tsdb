/* SPDX-License-Identifier: AGPL-3.0-only */
/*
 * The usage log (--usage-log DIR; docs/usage-log.md has the format and how to add it up): what every tenant used, as
 * JSON lines in DIR/usage-YYYYMMDD.jsonl (UTC days, mode 0600).
 *
 *   kind "interval"  one line per tenant and interval: its counters since its line before, the storage of the volumes
 *                    this server leads, its connections. Exact: a count leaves the server once, in one whole line.
 *   kind "event"     one line per request, with the user. Best effort: dropped ones are counted per tenant
 *                    (events_dropped); --no-usage-log-events turns them off.
 *
 * Off by default, and then no request pays for it but for one relaxed load. Never on the metrics port (no login there).
 */
#ifndef TSDBD_USAGELOG_H
#define TSDBD_USAGELOG_H

#include "tsdb.h"
#include "users.h"

#include <stdbool.h>
#include <stdint.h>

struct usagelog_event {
    uint64_t ts_ms;      /* when the request ended */
    uint64_t elapsed_us; /* wall time, waits included: not CPU time */
    uint64_t bytes_read, rows_decoded, result_rows, ingested_rows, net_rx_bytes, net_tx_bytes;
    const char *op; /* a string literal */
    int32_t status;
    uint16_t slot; /* the tenant (tenants.h) */
    char user[USER_NAME_MAX + 1];
};

enum usagelog_role { UL_WRITER, UL_READER /* --read-only or --follow: another server's storage */, UL_MEMBER };

struct usagelog_cfg {
    const char *dir;
    int interval_s; /* 1 to 86400 */
    bool events;
    enum usagelog_role role;
    const char *cluster_id; /* until cluster_self_id knows better */
    uint32_t node_id;
};

/* Makes DIR (its parent must exist), takes its lock (one server per directory) and opens today's file, so that a
 * directory that cannot be written refuses the start: 0, or a negative TSDB_ERR_* after a line that says why. */
int usagelog_open(const struct usagelog_cfg *cfg);
/* Starts counting and the thread that writes: after everything it reads has started, before the first request. */
int usagelog_start(tsdb *db);
/* True from usagelog_open on: requests are counted. */
bool usagelog_enabled(void);
/* Queues one event; never waits for the disk. */
void usagelog_event(const struct usagelog_event *ev);
/* The server begins to stop: a cluster member's lines say nothing for certain about its storage from here on. */
void usagelog_closing(void);
/* Writes what is left and ends the thread, within a few seconds even when DIR hangs; nothing reads db after it. */
void usagelog_stop(void);

#endif
