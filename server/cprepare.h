/* SPDX-License-Identifier: AGPL-3.0-only */
/*
 * Rolling-upgrade node prepare admin protocol & Raft-leader duty (docs/design-cluster-data.md E38, §14.1 step 3; P1):
 *   - CLUSTER_OP_NODE_PREPARE (30): on the Raft leader, prepares one member at a time for rolling upgrade (or cancels
 *     an active prepare), verifying compat triple, no other prepared member, and margin >= 1 without the member across
 *     every volume it participates in (both young log group and EC settled tier).
 *   - cprepare_duty(): Raft-leader duty (resumed by a new Raft leader from committed meta_state) that drains the
 *     prepared member's volume leaderships one at a time via R4 planned transfers, hands off Raft leadership via
 *     raft_transfer() once it leads zero volumes, and automatically commits META_OP_NODE_PREPARE_END when the member
 *     rejoins with a higher incarnation and is back in every ISR and stripe group, or upon until_ms expiry.
 */
#ifndef TSDBD_CPREPARE_H
#define TSDBD_CPREPARE_H

#include <stddef.h>
#include <stdint.h>

#include "meta.h"

enum { CLUSTER_PREPARE_CANCEL = 1 };

#define CLUSTER_PREPARE_DEFAULT_S 1800u /* 30m default --for duration (E38) */
#define CLUSTER_PREPARE_REQ_LEN 28u

/* Encode/decode CLUSTER_OP_NODE_PREPARE (30) request body (28 bytes):
 *   u32 node_id, u32 for_s, u32 flags, u32 triple[3], u32 target_level.
 * Encode returns CLUSTER_PREPARE_REQ_LEN on success, 0 on error.
 * Decode returns 0 on success, -1 on malformed input. */
size_t cprepare_req_encode(uint32_t node_id, uint32_t for_s, uint32_t flags, const uint32_t triple[3],
                           uint32_t target_level, uint8_t *out, size_t cap);
int cprepare_req_decode(const uint8_t *p, size_t n, uint32_t *node_id, uint32_t *for_s, uint32_t *flags,
                        uint32_t triple[3], uint32_t *target_level);

/* Cluster-thread entry points (server/cluster.c and server/cupgrade.c): */
void cprepare_admin(uint64_t conn, uint32_t reqid, const uint8_t *body, size_t n);
void cprepare_observe(const struct meta_state *sm);
void cprepare_state_replaced(const struct meta_state *sm);
void cprepare_duty(uint64_t now);
void cprepare_reset(void);
/* State of the prepared member (Raft leader, cluster thread): CPREP_READY when it leads no volume, is not the Raft leader and
 * stopping it keeps every margin and the voter majority; CPREP_UNSAFE when it is drained but that no longer holds (why[]
 * says what: a replica or voter died after the prepare was accepted); CPREP_NONE otherwise, when none is prepared, or while the prepared member is not up and heard on the incarnation
 * the prepare began with (stopped, or back and catching up). */
enum { CPREP_NONE = 0, CPREP_READY = 1, CPREP_UNSAFE = 2 };
int cprepare_ready_state(const struct meta_state *sm, uint32_t raft_leader, uint64_t now, char *why, size_t wn);

#endif /* TSDBD_CPREPARE_H */
