/* SPDX-License-Identifier: AGPL-3.0-only */
/*-------------------------------------------------------------------------
 *
 * cs_io_uring.h
 *	  The io_uring backend for cs_io, and the options it opens with.
 *
 * Separate from cs_io.h so that nothing which only needs the interface has
 * to pull in liburing. cs_io_uring.c says how the backend works.
 *
 *-------------------------------------------------------------------------
 */
#ifndef ISO_CHUNKSTORE_CS_IO_URING_H
#define ISO_CHUNKSTORE_CS_IO_URING_H

#include "chunkstore/cs_io.h"

typedef struct {
	bool read_only;
	bool direct;
	bool create;
	uint64_t size;
	uint32_t block_size;

	unsigned queue_depth; /* 0 selects 64 */

	/* The caller promises that one thread and only one thread will ever issue on this device.
	 * Buys IORING_SETUP_SINGLE_ISSUER and DEFER_TASKRUN, and costs a crash if the promise is
	 * broken -- so the default is the safe one. */
	bool single_issuer;

	/* Size of the registered bounce buffer; 0 disables fixed IO, and 0 is the default.
	 *
	 * Fixed IO trades a memcpy for the page pinning the kernel does per operation, and on this
	 * host the memcpy costs more at every size measured -- 4 KiB buffered writes run at
	 * 1356 ns with it and 1172 ns without, and the gap widens with size (bench_chunkstore,
	 * section 13a). The option stays because the balance depends on how expensive pinning is,
	 * which is a property of the kernel and the memory layout rather than of this code. */
	size_t bounce_bytes;
} cs_io_uring_opts;

void cs_io_uring_opts_defaults(cs_io_uring_opts *o);

cs_io *cs_io_uring_open(const char *path, const cs_io_uring_opts *opts, char *err, size_t errsize);

#ifdef ISO_DEBUG
/* A test seam (#574), compiled only into debug builds, as `iso_pwrite_hook` is. When set, it is
 * called at each point below with the value the ring gave (0 before a submit or a wait) and
 * returns the value to use instead:
 *   SUBMIT: before io_uring_submit. Any value but 0 skips the submit and is its result; the
 *	   SQE stays in the ring, as it does when the kernel refuses an io_uring_enter (a
 *	   negative errno) or says it took an SQE it did not (a positive count).
 *   WAIT:   before io_uring_wait_cqe. A negative errno skips the wait and is its result; the
 *	   operation stays in flight, as it does when a signal interrupts the wait. A positive
 *	   value skips it too, and the wait returns 0 with no completion.
 *   RESULT: with the completion's result, which it may replace (say with -EAGAIN).
 * The seam is not consulted where a broken ring takes its operation back (ring_reap). */
typedef enum {
	CS_URING_SEAM_SUBMIT,
	CS_URING_SEAM_WAIT,
	CS_URING_SEAM_RESULT,
} cs_io_uring_seam_point;
extern int (*cs_io_uring_seam)(cs_io_uring_seam_point at, int res);
/* How many submissions and completions the ring of `io` (a ring backend) holds that no one has
 * taken: 0 whenever no operation is running, broken ring or not, except for the one SQE a
 * submit that could never be made leaves in the submission queue (#574). */
unsigned cs_io_uring_held(cs_io *io);
#endif

#endif /* ISO_CHUNKSTORE_CS_IO_URING_H */
