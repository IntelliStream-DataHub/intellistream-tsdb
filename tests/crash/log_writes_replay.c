/* SPDX-License-Identifier: AGPL-3.0-only */
/*
 * log_writes_replay: zero-dependency Linux dm-log-writes log inspector and crash replayer.
 *
 * Reads the on-disk log written by the Linux kernel dm-log-writes target (drivers/md/dm-log-writes.c):
 *   - Sector 0 (super.sectorsize bytes): struct log_write_super
 *   - Entry stream starting at sector 1: each entry header occupies one sector (or more if
 *     sizeof(header) + data_len > sectorsize) followed by nr_sectors * sectorsize bytes of data
 *     unless LOG_DISCARD_FLAG or LOG_MARK_FLAG is set.
 *
 * Modes:
 *   log-writes-replay --inspect LOG
 *       Print superblock summary, barrier counts, and all MARK entries.
 *   log-writes-replay --list-barriers LOG
 *       Emit one tab-separated line per FLUSH/FUA/MARK entry:
 *         <entry_idx> <kind> <last_mark> <mark_name>
 *   log-writes-replay --replay LOG TARGET [options]
 *       --end-entry N        Replay entries [0, N) onto TARGET (pre-zeroed or base image).
 *       --to-mark LABEL      Replay entries up to and including MARK LABEL.
 *       --after-flush K      Replay deterministically up to flush/FUA boundary K (0-based),
 *                            where boundary K is the K-th entry with FLUSH or FUA set.
 *       --reorder-seed S     With --after-flush K: in the volatile window (entries strictly
 *                            after boundary K up to boundary K+1), apply a pseudo-random
 *                            subset of writes (simulating volatile disk write-cache reordering).
 *       --keep-pct P         Percentage (0..100, default 50) of volatile-window writes to keep
 *                            when --reorder-seed is set.
 *       --tear               With --reorder-seed: also tear multi-sector volatile writes to a
 *                            random 512-byte sector prefix.
 *       --drop-tail          With --after-flush K (default when --reorder-seed is omitted):
 *                            drop all writes after boundary K (strict power loss at flush K).
 *       --print-last-mark    Print the name of the last MARK included before/at the cutoff.
 */
#define _GNU_SOURCE
#include <errno.h>
#include <fcntl.h>
#include <inttypes.h>
#include <stdbool.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>
#include <unistd.h>

#define WRITE_LOG_MAGIC   0x6a736677736872ULL
#define WRITE_LOG_VERSION 1ULL

#define LOG_FLUSH_FLAG    (1ULL << 0)
#define LOG_FUA_FLAG      (1ULL << 1)
#define LOG_DISCARD_FLAG  (1ULL << 2)
#define LOG_MARK_FLAG     (1ULL << 3)
#define LOG_METADATA_FLAG (1ULL << 4)

struct log_write_super {
    uint64_t magic;
    uint64_t version;
    uint64_t nr_entries;
    uint32_t sectorsize;
};

struct log_write_entry {
    uint64_t sector;
    uint64_t nr_sectors;
    uint64_t flags;
    uint64_t data_len;
};

struct entry_index {
    uint64_t file_off;   /* byte offset of header in log file */
    uint64_t data_off;   /* byte offset of payload sectors in log file */
    uint64_t sector;     /* target sector (in super.sectorsize units) */
    uint64_t nr_sectors; /* number of target sectors */
    uint64_t flags;
    uint64_t data_len;
    char *mark;          /* NUL-terminated mark label if LOG_MARK_FLAG */
};

static uint64_t splitmix64(uint64_t *state) {
    uint64_t z = (*state += 0x9e3779b97f4a7c15ULL);
    z = (z ^ (z >> 30)) * 0xbf58476d1ce4e5b9ULL;
    z = (z ^ (z >> 27)) * 0x94d049bb133111ebULL;
    return z ^ (z >> 31);
}

static int pread_full(int fd, void *buf, size_t len, uint64_t off) {
    uint8_t *p = (uint8_t *)buf;
    size_t done = 0;
    while (done < len) {
        ssize_t n = pread(fd, p + done, len - done, (off_t)(off + done));
        if (n < 0) {
            if (errno == EINTR) continue;
            return -1;
        }
        if (n == 0) {
            errno = EIO;
            return -1;
        }
        done += (size_t)n;
    }
    return 0;
}

static int pwrite_full(int fd, const void *buf, size_t len, uint64_t off) {
    const uint8_t *p = (const uint8_t *)buf;
    size_t done = 0;
    while (done < len) {
        ssize_t n = pwrite(fd, p + done, len - done, (off_t)(off + done));
        if (n < 0) {
            if (errno == EINTR) continue;
            return -1;
        }
        done += (size_t)n;
    }
    return 0;
}

static int zero_range(int fd, uint64_t off, uint64_t len) {
    static uint8_t zbuf[65536];
    uint64_t done = 0;
    while (done < len) {
        size_t chunk = (len - done > sizeof(zbuf)) ? sizeof(zbuf) : (size_t)(len - done);
        if (pwrite_full(fd, zbuf, chunk, off + done) < 0) return -1;
        done += chunk;
    }
    return 0;
}

static uint64_t round_up_u64(uint64_t v, uint64_t align) {
    return ((v + align - 1) / align) * align;
}

static int parse_u64_arg(const char *opt, const char *val, uint64_t *out) {
    if (!val || !val[0] || val[0] == '-') {
        fprintf(stderr, "log-writes-replay: invalid %s value: %s\n", opt, val ? val : "(null)");
        return -1;
    }
    char *end = NULL;
    errno = 0;
    unsigned long long v = strtoull(val, &end, 10);
    if (errno != 0 || !end || *end != '\0') {
        fprintf(stderr, "log-writes-replay: invalid %s value: %s\n", opt, val);
        return -1;
    }
    *out = (uint64_t)v;
    return 0;
}

static void free_log_index(struct entry_index *arr, uint64_t n);

static int load_log_index(int fd, struct log_write_super *sup, struct entry_index **out_entries,
                          uint64_t *out_count) {
    struct stat st;
    if (fstat(fd, &st) < 0) {
        perror("fstat log");
        return -1;
    }
    if (pread_full(fd, sup, sizeof(*sup), 0) < 0) {
        perror("read superblock");
        return -1;
    }
    if (sup->magic != WRITE_LOG_MAGIC) {
        fprintf(stderr, "log-writes-replay: bad magic 0x%016" PRIx64 " (want 0x%016" PRIx64 ")\n",
                sup->magic, (uint64_t)WRITE_LOG_MAGIC);
        return -1;
    }
    if (sup->version != WRITE_LOG_VERSION) {
        fprintf(stderr, "log-writes-replay: unsupported version %" PRIu64 "\n", sup->version);
        return -1;
    }
    if (sup->sectorsize < 512 || (sup->sectorsize & (sup->sectorsize - 1)) != 0 ||
        sup->sectorsize > 65536) {
        fprintf(stderr, "log-writes-replay: invalid sectorsize %" PRIu32 "\n", sup->sectorsize);
        return -1;
    }

    uint64_t ss = sup->sectorsize;
    uint64_t n = sup->nr_entries;
    if (S_ISREG(st.st_mode) && st.st_size > 0) {
        uint64_t max_possible = (uint64_t)st.st_size / ss;
        if (n > max_possible) {
            fprintf(stderr, "log-writes-replay: nr_entries %" PRIu64 " exceeds max %" PRIu64 " for log size\n",
                    n, max_possible);
            n = max_possible;
        }
    }
    if (n > (64ULL << 20)) {
        fprintf(stderr, "log-writes-replay: absurd nr_entries %" PRIu64 "\n", n);
        return -1;
    }
    struct entry_index *arr = NULL;
    if (n > 0) {
        arr = calloc((size_t)n, sizeof(*arr));
        if (!arr) {
            perror("calloc");
            return -1;
        }
    }

    uint64_t off = ss; /* sector 1 */
    uint64_t parsed = 0;
    for (uint64_t i = 0; i < n; i++) {
        struct log_write_entry e;
        if (pread_full(fd, &e, sizeof(e), off) < 0) {
            /* Log file may have been truncated at end if captured during active writes */
            fprintf(stderr, "log-writes-replay: truncated log at entry %" PRIu64 "/%" PRIu64 "\n",
                    i, n);
            break;
        }
        arr[i].file_off = off;
        arr[i].sector = e.sector;
        arr[i].nr_sectors = e.nr_sectors;
        arr[i].flags = e.flags;
        arr[i].data_len = e.data_len;

        uint64_t hdr_bytes = ss;
        if (e.data_len > 0) {
            if (e.data_len > 1024 * 1024) {
                fprintf(stderr, "log-writes-replay: absurd data_len %" PRIu64 " at entry %" PRIu64 "\n",
                        e.data_len, i);
                break;
            }
            hdr_bytes = round_up_u64(sizeof(e) + e.data_len, ss);
            if (e.flags & LOG_MARK_FLAG) {
                arr[i].mark = malloc((size_t)e.data_len + 1);
                if (!arr[i].mark) {
                    perror("malloc");
                    free_log_index(arr, i);
                    return -1;
                }
                if (pread_full(fd, arr[i].mark, (size_t)e.data_len, off + sizeof(e)) < 0) {
                    free(arr[i].mark);
                    arr[i].mark = NULL;
                    break;
                }
                arr[i].mark[e.data_len] = '\0';
            }
        }
        off += hdr_bytes;
        arr[i].data_off = off;

        bool has_data = !(e.flags & (LOG_DISCARD_FLAG | LOG_MARK_FLAG)) && e.nr_sectors > 0;
        if (has_data) {
            if (e.nr_sectors > (UINT64_MAX / ss)) {
                fprintf(stderr, "log-writes-replay: nr_sectors overflow at entry %" PRIu64 "\n", i);
                break;
            }
            off += e.nr_sectors * ss;
        }
        parsed++;
    }

    *out_entries = arr;
    *out_count = parsed;
    return 0;
}

static void free_log_index(struct entry_index *arr, uint64_t n) {
    if (!arr) return;
    for (uint64_t i = 0; i < n; i++) free(arr[i].mark);
    free(arr);
}

static int apply_entry(int log_fd, int tgt_fd, uint32_t ss, const struct entry_index *e,
                       uint64_t max_sectors, uint8_t *io_buf, size_t io_buf_sz) {
    if (e->flags & LOG_MARK_FLAG) return 0;
    if (e->nr_sectors == 0) return 0;

    uint64_t nsec = e->nr_sectors;
    if (max_sectors > 0 && max_sectors < nsec) nsec = max_sectors;
    uint64_t tgt_off = e->sector * (uint64_t)ss;
    uint64_t total_bytes = nsec * (uint64_t)ss;

    if (e->flags & LOG_DISCARD_FLAG) {
        return zero_range(tgt_fd, tgt_off, total_bytes);
    }

    uint64_t done = 0;
    while (done < total_bytes) {
        size_t chunk = (total_bytes - done > io_buf_sz) ? io_buf_sz : (size_t)(total_bytes - done);
        if (pread_full(log_fd, io_buf, chunk, e->data_off + done) < 0) return -1;
        if (pwrite_full(tgt_fd, io_buf, chunk, tgt_off + done) < 0) return -1;
        done += chunk;
    }
    return 0;
}

static void usage(void) {
    fprintf(stderr,
            "Usage:\n"
            "  log-writes-replay --inspect LOG [--stop-at-mark LABEL]\n"
            "  log-writes-replay --list-barriers LOG [--stop-at-mark LABEL]\n"
            "  log-writes-replay --replay LOG TARGET [--end-entry N | --to-mark LABEL | --after-flush K]\n"
            "                    [--stop-at-mark LABEL] [--reorder-seed S] [--keep-pct P] [--tear] [--print-last-mark]\n");
}

int main(int argc, char **argv) {
    if (argc < 3) {
        usage();
        return 2;
    }

    enum { MODE_NONE, MODE_INSPECT, MODE_LIST, MODE_REPLAY } mode = MODE_NONE;
    const char *log_path = NULL;
    const char *tgt_path = NULL;
    bool has_end_entry = false;
    uint64_t end_entry = 0;
    const char *to_mark = NULL;
    const char *stop_at_mark = NULL;
    bool has_after_flush = false;
    uint64_t after_flush = 0;
    bool has_reorder = false;
    uint64_t reorder_seed = 0;
    uint64_t keep_pct = 50;
    bool tear = false;
    bool print_last_mark = false;

    for (int i = 1; i < argc; i++) {
        if (strcmp(argv[i], "--inspect") == 0 && i + 1 < argc) {
            mode = MODE_INSPECT;
            log_path = argv[++i];
        } else if (strcmp(argv[i], "--list-barriers") == 0 && i + 1 < argc) {
            mode = MODE_LIST;
            log_path = argv[++i];
        } else if (strcmp(argv[i], "--replay") == 0 && i + 2 < argc) {
            mode = MODE_REPLAY;
            log_path = argv[++i];
            tgt_path = argv[++i];
        } else if (strcmp(argv[i], "--end-entry") == 0 && i + 1 < argc) {
            has_end_entry = true;
            if (parse_u64_arg("--end-entry", argv[++i], &end_entry) < 0) return 2;
        } else if (strcmp(argv[i], "--to-mark") == 0 && i + 1 < argc) {
            to_mark = argv[++i];
        } else if (strcmp(argv[i], "--stop-at-mark") == 0 && i + 1 < argc) {
            stop_at_mark = argv[++i];
        } else if (strcmp(argv[i], "--after-flush") == 0 && i + 1 < argc) {
            has_after_flush = true;
            if (parse_u64_arg("--after-flush", argv[++i], &after_flush) < 0) return 2;
        } else if (strcmp(argv[i], "--reorder-seed") == 0 && i + 1 < argc) {
            has_reorder = true;
            if (parse_u64_arg("--reorder-seed", argv[++i], &reorder_seed) < 0) return 2;
        } else if (strcmp(argv[i], "--keep-pct") == 0 && i + 1 < argc) {
            if (parse_u64_arg("--keep-pct", argv[++i], &keep_pct) < 0 || keep_pct > 100) {
                fprintf(stderr, "log-writes-replay: --keep-pct must be 0..100\n");
                return 2;
            }
        } else if (strcmp(argv[i], "--tear") == 0) {
            tear = true;
        } else if (strcmp(argv[i], "--print-last-mark") == 0) {
            print_last_mark = true;
        } else {
            fprintf(stderr, "log-writes-replay: unknown option: %s\n", argv[i]);
            usage();
            return 2;
        }
    }

    if (mode == MODE_NONE || !log_path) {
        usage();
        return 2;
    }

    int log_fd = open(log_path, O_RDONLY);
    if (log_fd < 0) {
        perror(log_path);
        return 1;
    }

    struct log_write_super sup;
    struct entry_index *entries = NULL;
    uint64_t count = 0;
    if (load_log_index(log_fd, &sup, &entries, &count) < 0) {
        close(log_fd);
        return 1;
    }

    uint64_t total_parsed = count;
    if (stop_at_mark) {
        bool found_stop = false;
        for (uint64_t i = 0; i < count; i++) {
            if ((entries[i].flags & LOG_MARK_FLAG) && entries[i].mark &&
                strcmp(entries[i].mark, stop_at_mark) == 0) {
                count = i; /* exclude stop_at_mark and everything after it (e.g. post-kill umount flushes) */
                found_stop = true;
                break;
            }
        }
        if (!found_stop) {
            fprintf(stderr, "log-writes-replay: --stop-at-mark '%s' not found in log\n", stop_at_mark);
            free_log_index(entries, total_parsed);
            close(log_fd);
            return 1;
        }
    }

    if (mode == MODE_INSPECT) {
        uint64_t n_flush = 0, n_fua = 0, n_discard = 0, n_mark = 0, n_write = 0;
        for (uint64_t i = 0; i < count; i++) {
            uint64_t f = entries[i].flags;
            if (f & LOG_FLUSH_FLAG) n_flush++;
            if (f & LOG_FUA_FLAG) n_fua++;
            if (f & LOG_DISCARD_FLAG) n_discard++;
            if (f & LOG_MARK_FLAG) n_mark++;
            else if (!(f & LOG_DISCARD_FLAG) && entries[i].nr_sectors > 0) n_write++;
        }
        printf("magic=0x%016" PRIx64 " version=%" PRIu64 " sectorsize=%" PRIu32
               " super_entries=%" PRIu64 " parsed=%" PRIu64 "\n",
               sup.magic, sup.version, sup.sectorsize, sup.nr_entries, count);
        printf("writes=%" PRIu64 " flushes=%" PRIu64 " fua=%" PRIu64 " discards=%" PRIu64
               " marks=%" PRIu64 "\n",
               n_write, n_flush, n_fua, n_discard, n_mark);
        for (uint64_t i = 0; i < count; i++) {
            if (entries[i].flags & LOG_MARK_FLAG) {
                printf("mark entry=%" PRIu64 " label=%s\n",
                       i, entries[i].mark ? entries[i].mark : "");
            }
        }
        free_log_index(entries, total_parsed);
        close(log_fd);
        return 0;
    }

    if (mode == MODE_LIST) {
        const char *last_mark = "-";
        uint64_t barrier_idx = 0;
        for (uint64_t i = 0; i < count; i++) {
            uint64_t f = entries[i].flags;
            if (f & LOG_MARK_FLAG) {
                last_mark = entries[i].mark ? entries[i].mark : "";
                printf("%" PRIu64 "\tMARK\t%" PRIu64 "\t%s\n", i, barrier_idx, last_mark);
            } else if (f & (LOG_FLUSH_FLAG | LOG_FUA_FLAG)) {
                const char *kind = ((f & LOG_FLUSH_FLAG) && (f & LOG_FUA_FLAG)) ? "FLUSH+FUA"
                                   : (f & LOG_FUA_FLAG)                         ? "FUA"
                                                                                : "FLUSH";
                printf("%" PRIu64 "\t%s\t%" PRIu64 "\t%s\n", i, kind, barrier_idx, last_mark);
                barrier_idx++;
            }
        }
        free_log_index(entries, total_parsed);
        close(log_fd);
        return 0;
    }

    /* MODE_REPLAY */
    int tgt_fd = open(tgt_path, O_RDWR);
    if (tgt_fd < 0) {
        perror(tgt_path);
        free_log_index(entries, total_parsed);
        close(log_fd);
        return 1;
    }

    uint64_t det_end = count;     /* deterministic replay [0, det_end) */
    uint64_t vol_end = count;     /* volatile window [det_end, vol_end) */

    if (has_end_entry) {
        det_end = (end_entry <= count) ? end_entry : count;
        vol_end = det_end;
    } else if (to_mark) {
        bool found = false;
        for (uint64_t i = 0; i < count; i++) {
            if ((entries[i].flags & LOG_MARK_FLAG) && entries[i].mark &&
                strcmp(entries[i].mark, to_mark) == 0) {
                det_end = i + 1;
                vol_end = det_end;
                found = true;
                break;
            }
        }
        if (!found) {
            fprintf(stderr, "log-writes-replay: mark '%s' not found\n", to_mark);
            close(tgt_fd);
            free_log_index(entries, total_parsed);
            close(log_fd);
            return 1;
        }
    } else if (has_after_flush) {
        uint64_t b = 0;
        bool found = false;
        for (uint64_t i = 0; i < count; i++) {
            if (entries[i].flags & (LOG_FLUSH_FLAG | LOG_FUA_FLAG)) {
                if (b == after_flush) {
                    /*
                     * A FLUSH (REQ_PREFLUSH) guarantees all strictly prior writes [0, i) are
                     * durable; if it also carries payload without FUA, that payload belongs
                     * to the volatile window starting at i. A FUA entry guarantees its own
                     * payload is durable, so det_end includes i (i + 1).
                     */
                    det_end = (entries[i].flags & LOG_FUA_FLAG) ? (i + 1) : i;
                    found = true;
                    /* Find next flush/FUA boundary for volatile write-cache window */
                    vol_end = count;
                    for (uint64_t j = i + 1; j < count; j++) {
                        if (entries[j].flags & (LOG_FLUSH_FLAG | LOG_FUA_FLAG)) {
                            vol_end = j;
                            break;
                        }
                    }
                    break;
                }
                b++;
            }
        }
        if (!found) {
            fprintf(stderr, "log-writes-replay: flush boundary %" PRIu64 " not found (only %" PRIu64 " barriers)\n",
                    after_flush, b);
            close(tgt_fd);
            free_log_index(entries, total_parsed);
            close(log_fd);
            return 1;
        }
    }

    size_t io_buf_sz = 256 * 1024;
    uint8_t *io_buf = malloc(io_buf_sz);
    if (!io_buf) {
        perror("malloc");
        close(tgt_fd);
        free_log_index(entries, total_parsed);
        close(log_fd);
        return 1;
    }

    const char *last_mark = "-";
    for (uint64_t i = 0; i < det_end; i++) {
        if (entries[i].flags & LOG_MARK_FLAG) {
            if (entries[i].mark) last_mark = entries[i].mark;
            continue;
        }
        if (apply_entry(log_fd, tgt_fd, sup.sectorsize, &entries[i], 0, io_buf, io_buf_sz) < 0) {
            perror("apply_entry");
            free(io_buf);
            close(tgt_fd);
            free_log_index(entries, total_parsed);
            close(log_fd);
            return 1;
        }
    }

    uint64_t vol_applied = 0, vol_dropped = 0, vol_torn = 0;
    if (has_reorder && vol_end > det_end) {
        uint64_t rng = reorder_seed ^ (det_end * 0x9e3779b97f4a7c15ULL);
        for (uint64_t i = det_end; i < vol_end; i++) {
            if (entries[i].flags & LOG_MARK_FLAG) continue;
            if (entries[i].nr_sectors == 0) continue;
            uint64_t r = splitmix64(&rng) % 100;
            if (r >= keep_pct) {
                vol_dropped++;
                continue;
            }
            uint64_t max_sec = 0;
            if (tear && entries[i].nr_sectors > 1 && !(entries[i].flags & LOG_DISCARD_FLAG)) {
                if ((splitmix64(&rng) & 3ULL) == 0) {
                    max_sec = 1 + (splitmix64(&rng) % (entries[i].nr_sectors - 1));
                    vol_torn++;
                }
            }
            if (apply_entry(log_fd, tgt_fd, sup.sectorsize, &entries[i], max_sec, io_buf, io_buf_sz) < 0) {
                perror("apply_entry(volatile)");
                free(io_buf);
                close(tgt_fd);
                free_log_index(entries, total_parsed);
                close(log_fd);
                return 1;
            }
            vol_applied++;
        }
    }

    if (fsync(tgt_fd) < 0) {
        perror("fsync target");
        free(io_buf);
        close(tgt_fd);
        free_log_index(entries, total_parsed);
        close(log_fd);
        return 1;
    }

    if (print_last_mark) {
        printf("%s\n", last_mark);
    } else if (has_reorder) {
        fprintf(stderr, "log-writes-replay: replayed %" PRIu64 " durable + %" PRIu64
                " volatile (%" PRIu64 " dropped, %" PRIu64 " torn) last_mark=%s\n",
                det_end, vol_applied, vol_dropped, vol_torn, last_mark);
    }

    free(io_buf);
    close(tgt_fd);
    free_log_index(entries, total_parsed);
    close(log_fd);
    return 0;
}
