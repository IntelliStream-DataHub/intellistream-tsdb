/* SPDX-License-Identifier: Apache-2.0 */
/*
 * Client-side RDMA verbs transport for tsdbc (RC queue pair, SEND/RECV with credits, dlopen libibverbs).
 * Speaks the same 40-byte endpoint and 8-byte DATA/CREDIT message framing as tsdbd's server/plrdma.c, so a TCP
 * client connection can upgrade to InfiniBand/RoCE via TSDB_OP_RDMA_UPGRADE without requiring IPoIB.
 */
#ifndef TSDB_RDMA_CLIENT_H
#define TSDB_RDMA_CLIENT_H

#include "tsdb_protocol.h"

#include <stddef.h>
#include <stdint.h>
#include <sys/uio.h>

typedef struct tsdbc_rdma tsdbc_rdma;

/* Allocates a client RC queue pair in INIT with pre-posted receives and encodes its 40-byte endpoint into ep_out.
 * dev_spec: NULL (first active InfiniBand port), "DEV", or "DEV:PORT".
 * Returns NULL with an error message in err on failure (e.g. libibverbs missing, no active port, memlock limit). */
tsdbc_rdma *tsdbc_rdma_create(const char *dev_spec, uint8_t ep_out[TSDB_RDMA_EP_LEN], char *err, size_t errlen);

/* Transitions the queue pair INIT -> RTR -> RTS using the server's 40-byte endpoint, then performs the 24-byte
 * RDMA_HELLO / RDMA_READY token probe on the QP within timeout_ms (0: 5000 ms).
 * poll_us: busy-poll CQ duration before sleeping in poll() (0: default 25 us; < 0: disable; overridden by
 * TSDBC_RDMA_POLL_US env var, clamped to 0..1000 us). */
int tsdbc_rdma_connect(tsdbc_rdma *r, const uint8_t peer_ep[TSDB_RDMA_EP_LEN],
                       const uint8_t token[TSDB_RDMA_TOKEN_LEN], int tcp_fd, int poll_us, int timeout_ms,
                       char *err, size_t errlen);

/* Blocking vectored write over the upgraded RDMA connection; returns total bytes sent or -1 (errno). */
ssize_t tsdbc_rdma_writev(tsdbc_rdma *r, const struct iovec *iov, int n, int tcp_fd, int timeout_ms);

/* Blocking read of up to n bytes over the upgraded RDMA connection; returns bytes read (> 0), 0 on EOF, -1 (errno). */
ssize_t tsdbc_rdma_read(tsdbc_rdma *r, void *dst, size_t n, int tcp_fd, int timeout_ms);

/* Drains the queue pair (ERR + markers), destroys QP/CQ/channel, deregisters and unmaps buffers. */
void tsdbc_rdma_close(tsdbc_rdma *r);

#endif
