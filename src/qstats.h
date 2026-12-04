/* SPDX-License-Identifier: AGPL-3.0-only */
/* For a thread that runs requests of several users (tsdbd's workers). Internal. */
#ifndef TSDB_QSTATS_H
#define TSDB_QSTATS_H

/* tsdb_last_query_stats says zero until the calling thread runs another query: without it, a request refused before the
 * engine would be taken to have done the work of the query the thread ran before it, for someone else. */
void query_stats_forget(void);

#endif
