/* SPDX-License-Identifier: AGPL-3.0-only */
/*
 * Rolling upgrade admin protocol & helpers (docs/design-cluster-data.md E37, E38, §14.1; P1):
 *   - CLUSTER_OP_UPGRADE_STATUS (28): cluster compat triple, cluster version, mixed-builds duration, prepared state,
 *     and per-member HBS_BUILD / heartbeat table.
 *   - CLUSTER_OP_UPGRADE_FINISH (29): raise cluster version via META_OP_CLUSTER_VERSION once every non-OUT /
 *     non-DESTROYED member (excluding DOWN members explicitly named via --without) reports max_level >= target.
 */
#ifndef TSDBD_CUPGRADE_H
#define TSDBD_CUPGRADE_H

#include <stddef.h>
#include <stdint.h>

#include "cluster.h"

#define CLUSTER_UPGRADE_STATUS_WIRE_VER 1u
#define CLUSTER_UPGRADE_WITHOUT_MAX 64u

struct cluster_upgrade_member {
    uint32_t id;
    uint8_t state;                     /* enum meta_member_state */
    uint8_t have_build;                /* 1 if HBS_BUILD heard from current (or newer) incarnation */
    uint8_t prepared;                  /* 1 if this member is currently meta_prepared() */
    uint32_t triple[3];                /* {disk, meta, peer} from HBS_BUILD (0 if !have_build) */
    uint32_t max_level;                /* supported META_LEVEL from HBS_BUILD (0 if !have_build) */
    uint32_t rules_mask;               /* behaviour rules mask from HBS_BUILD (0 if !have_build) */
    uint64_t hb_age_ms;                /* last heartbeat age in ms (UINT64_MAX if never heard) */
    char build[CLUSTER_BUILD_MAX + 1]; /* NUL-terminated build string ("" if !have_build) */
};

struct cluster_upgrade_status {
    uint32_t cluster_triple[3]; /* recorded compat triple {disk, meta, peer} */
    uint32_t cluster_version;   /* committed cluster version (meta_cluster_version) */
    uint32_t self_level;        /* answering server's META_LEVEL */
    uint8_t mixed;              /* 1 while >= 2 distinct non-empty builds are reported among UP members */
    uint8_t prepared_ready;     /* 1 while prepared_node leads 0 volumes and is not Raft leader (E38) */
    uint8_t prepared_unsafe;    /* 1 while prepared_node is drained but stopping it would no longer keep its margins or the voter majority */
    uint64_t mixed_seconds;     /* monotonic seconds builds have been mixed (0 when homogeneous) */
    uint32_t prepared_node;     /* 0 when none (meta_prepared) */
    uint64_t prepared_until_ms; /* 0 when none */
    uint32_t prepared_triple[3];
    uint64_t wall_ms; /* server wall clock ms when built */
    uint32_t nmembers;
    struct cluster_upgrade_member *members; /* heap-allocated; freed by cupgrade_status_free() */
};

/* Decode a CLUSTER_OP_UPGRADE_STATUS reply body into *out. Returns 0 on success, -1 on malformed input. */
int cupgrade_status_decode(const uint8_t *buf, size_t len, struct cluster_upgrade_status *out);
void cupgrade_status_free(struct cluster_upgrade_status *st);

/* Encode/decode CLUSTER_OP_UPGRADE_FINISH request body: u32 nwithout + nwithout x u32 node_id.
 * cupgrade_finish_encode returns bytes written, or 0 on overflow/invalid args.
 * cupgrade_finish_decode accepts empty body (0 bytes -> nwithout=0) or exact 4 + 4*nwithout bytes; returns 0 or -1. */
size_t cupgrade_finish_encode(const uint32_t *without, uint32_t nwithout, uint8_t *out, size_t cap);
int cupgrade_finish_decode(const uint8_t *p, size_t n, uint32_t *without, uint32_t cap, uint32_t *nwithout);

#endif /* TSDBD_CUPGRADE_H */
