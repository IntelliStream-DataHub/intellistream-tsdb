/* SPDX-License-Identifier: AGPL-3.0-only */
/*
 * The margins of a cluster volume (server/margins.c; design-cluster-data.md E15, E24) on hand-made metadata copies,
 * and jepsen's judgement of a failed volume (tests/jepsen/outage_judge.h). No server: test_cluster margins runs them
 * end to end. `--mutant NAME` plants one of margins.h's bugs (or jepsenlost: the judgement forgets LOST); each must
 * fail a check here (Makefile, test-meta).
 */
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

static int judge_mut;
#define OUTAGE_JUDGE_MUT judge_mut
#include "jepsen/outage_judge.h"
#include "margins.h"

static int fails;
#define CHECK(c, ...)                                                                                                  \
    do {                                                                                                               \
        if (!(c)) {                                                                                                    \
            fprintf(stderr, "FAIL %s:%d: ", __FILE__, __LINE__);                                                      \
            fprintf(stderr, __VA_ARGS__);                                                                              \
            fputc('\n', stderr);                                                                                       \
            fails++;                                                                                                   \
        }                                                                                                              \
    } while (0)

static struct cluster_copy_member members[8];
static struct cluster_copy cp = {.self = 1, .nmembers = 8, .members = members};

static void members_up(void)
{
    for (uint32_t i = 0; i < 8; i++)
        members[i] = (struct cluster_copy_member){.id = i + 1, .state = META_UP};
}

static struct cluster_copy_vol ec42(void) /* ec=4+2 on nodes 1..6, replicas 1, 2, 3 all in sync */
{
    struct cluster_copy_vol v = {.number = 7, .redundancy = META_RED_EC, .ec_k = 4, .ec_m = 2, .nstripe = 6, .nrep = 3,
                                 .nisr = 3, .stripe_version = 1};
    for (uint32_t i = 0; i < 6; i++)
        v.stripe[i] = i + 1;
    for (uint32_t i = 0; i < 3; i++)
        v.rep[i].node = v.isr[i] = i + 1;
    return v;
}

int main(int argc, char **argv)
{
    int mut = MARGIN_MUT_NONE;
    if (argc == 3 && strcmp(argv[1], "--mutant") == 0) {
        if (strcmp(argv[2], "jepsenlost") == 0)
            judge_mut = 1;
        else if ((mut = margin_mutant_parse(argv[2])) <= 0 || mut == MARGIN_MUT_LOSTNOWAIT ||
                 mut == MARGIN_MUT_YOUNGCORRUPT) { /* tsdbd's own: tests/margin_mutants.sh */
            fprintf(stderr, "test_margins: no mutant %s\n", argv[2]);
            return 2;
        }
        printf("test_margins: mutant %s\n", argv[2]);
    }
    struct margins m;
    members_up();
    struct cluster_copy_vol v = ec42();

    /* a whole volume: two more losses on either tier */
    margins_of(&cp, &v, NULL, 0, false, mut, &m);
    CHECK(m.young == 2 && m.settled == 2 && m.tier == MARGIN_TIER_OK && m.present == 6,
          "whole 4+2: young %d settled %d tier %s present %u", m.young, m.settled, margin_tier_name(m.tier), m.present);

    /* a stripe member down: settled margin 1 (k positions plus one); the young tier keeps its ISR */
    members[4].state = META_DOWN;
    margins_of(&cp, &v, NULL, 0, false, mut, &m);
    CHECK(m.young == 2 && m.settled == 1 && m.tier == MARGIN_TIER_OK && m.away == 1,
          "node 5 down: young %d settled %d tier %s", m.young, m.settled, margin_tier_name(m.tier));
    /* DRAINING still serves its chunks; OUT and a member the copy does not know are away */
    members[4].state = META_DRAINING;
    margins_of(&cp, &v, NULL, 0, false, mut, &m);
    CHECK(m.settled == 2, "node 5 draining: settled %d, not 2", m.settled);
    members[4].state = META_OUT;
    v.stripe[5] = 42;
    margins_of(&cp, &v, NULL, 0, false, mut, &m);
    CHECK(m.settled == 0 && m.tier == MARGIN_TIER_OK, "node 5 out, position 5 on an unknown node: settled %d tier %s",
          m.settled, margin_tier_name(m.tier));
    v.stripe[5] = 6;

    /* a replica leaves the ISR: the young margin drops, whatever the replica count says */
    v.nisr = 2;
    v.isr[1] = 3;
    margins_of(&cp, &v, NULL, 0, false, mut, &m);
    CHECK(m.young == 1, "an ISR of 2 of 3 replicas: young %d, not 1", m.young);
    v.nisr = 0;
    margins_of(&cp, &v, NULL, 0, false, mut, &m);
    CHECK(m.young == -1, "an empty ISR: young %d, not -1", m.young);
    v = ec42();

    /* more than m away: unavailable (retryable), never lost while nobody declared the holders destroyed */
    members_up();
    members[0].state = members[1].state = members[2].state = META_DOWN;
    margins_of(&cp, &v, NULL, 0, false, mut, &m);
    CHECK(m.settled == -1 && m.tier == MARGIN_TIER_UNAVAILABLE, "three of 4+2 down: settled %d tier %s", m.settled,
          margin_tier_name(m.tier));
    /* the same with two of them declared destroyed: still unavailable (m destroyed is not lost) */
    uint32_t two[] = {1, 2};
    margins_of(&cp, &v, two, 2, false, mut, &m);
    CHECK(m.tier == MARGIN_TIER_UNAVAILABLE && m.destroyed == 2, "two destroyed, one down: tier %s destroyed %u",
          margin_tier_name(m.tier), m.destroyed);
    /* three destroyed (more than m): lost, even with their servers answering (a destroyed position never counts) */
    members_up();
    uint32_t three[] = {6, 1, 3};
    margins_of(&cp, &v, three, 3, false, mut, &m);
    CHECK(m.tier == MARGIN_TIER_LOST && m.destroyed == 3 && m.settled == -1, "three destroyed: tier %s destroyed %u "
          "settled %d", margin_tier_name(m.tier), m.destroyed, m.settled);
    /* R14 (r9-jc): a FILLING spare whose prev is META_DESTROYED still counts as destroyed until WHOLE */
    {
        struct cluster_copy_vol vf = ec42();
        members_up();
        members[0].state = META_DESTROYED;
        members[1].state = META_DESTROYED;
        members[2].state = META_DESTROYED;
        /* Spare node 7 takes position 2 as FILLING with prev = node 3 (META_DESTROYED): must still be tier=lost! */
        vf.stripe[2] = 7;
        vf.stripe_pos[2] = (struct meta_stripe_pos){.state = META_STRIPE_FILLING, .prev = 3, .set_ver = 2};
        margins_of(&cp, &vf, NULL, 0, false, mut, &m);
        CHECK(m.tier == MARGIN_TIER_LOST && m.destroyed == 3 && m.present == 3 && m.settled == -1,
              "filling spare over destroyed prev: tier %s destroyed %u present %u settled %d",
              margin_tier_name(m.tier), m.destroyed, m.present, m.settled);
        /* Once WHOLE, only 2 positions remain destroyed (<= m): tier=ok with margin 0. */
        vf.stripe_pos[2] = (struct meta_stripe_pos){.state = META_STRIPE_WHOLE, .prev = 0, .set_ver = 2};
        margins_of(&cp, &vf, NULL, 0, false, mut, &m);
        CHECK(m.tier == MARGIN_TIER_OK && m.destroyed == 2 && m.present == 4 && m.settled == 0,
              "spare reached WHOLE: tier %s destroyed %u present %u settled %d",
              margin_tier_name(m.tier), m.destroyed, m.present, m.settled);
        members_up();
    }
    /* unavailable wins over corrupt: short of k positions, a read is retried whatever damage was seen before */
    members[0].state = members[1].state = members[2].state = META_DOWN;
    margins_of(&cp, &v, NULL, 0, true, mut, &m);
    CHECK(m.tier == MARGIN_TIER_UNAVAILABLE, "three down and corrupt: %s, not unavailable", margin_tier_name(m.tier));
    members_up();
    /* lost wins over corrupt; corrupt is the state of a volume with every position there */
    margins_of(&cp, &v, three, 3, true, mut, &m);
    CHECK(m.tier == MARGIN_TIER_LOST, "lost and corrupt: %s", margin_tier_name(m.tier));
    margins_of(&cp, &v, NULL, 0, true, mut, &m);
    CHECK(m.tier == MARGIN_TIER_CORRUPT && m.settled == 2, "corrupt: %s", margin_tier_name(m.tier));
    /* a destroyed node outside the stripe group changes nothing */
    uint32_t other[] = {7, 8, 9};
    margins_of(&cp, &v, other, 3, false, mut, &m);
    CHECK(m.tier == MARGIN_TIER_OK && m.settled == 2, "destroyed outside the group: %s %d", margin_tier_name(m.tier),
          m.settled);

    /* a replicas volume: a young margin only */
    struct cluster_copy_vol r = {.number = 3, .nrep = 3, .nisr = 2, .isr = {1, 2},
                                 .rep = {{1, 0, 0}, {2, 0, 0}, {3, 0, 0}}};
    margins_of(&cp, &r, three, 3, true, mut, &m);
    CHECK(m.young == 1 && m.tier == MARGIN_TIER_NONE && m.settled == 0 && m.ec_m == 0,
          "replicas volume: young %d tier %s ec_m %u", m.young, margin_tier_name(m.tier), m.ec_m);

    /* a shared volume (NFS failover): every candidate is in its ISR, but they share one storage and hold no copies */
    struct cluster_copy_vol sh = {.number = 4, .kind = META_VOL_SHARED, .nrep = 3, .nisr = 3, .isr = {1, 2, 3},
                                  .rep = {{1, 0, 0}, {2, 0, 0}, {3, 0, 0}}};
    margins_of(&cp, &sh, NULL, 0, false, mut, &m);
    CHECK(m.young_na && m.young == 0 && m.tier == MARGIN_TIER_NONE, "shared volume: young_na %d young %d tier %s",
          m.young_na, m.young, margin_tier_name(m.tier));
    r.kind = META_VOL_REPLICATED;
    margins_of(&cp, &r, NULL, 0, false, mut, &m);
    CHECK(!m.young_na, "a replicated volume has a young margin");

    /* 6+2 with one away: margin 1 */
    struct cluster_copy_vol w = {.number = 9, .redundancy = META_RED_EC, .ec_k = 6, .ec_m = 2, .nstripe = 8, .nrep = 3,
                                 .nisr = 3};
    for (uint32_t i = 0; i < 8; i++)
        w.stripe[i] = 8 - i;
    members[7].state = META_DOWN;
    margins_of(&cp, &w, NULL, 0, false, mut, &m);
    CHECK(m.settled == 1 && m.present == 7, "6+2 with node 8 down: settled %d present %u", m.settled, m.present);
    members_up();

    /* R10 (D29): mixed-geometry settled margins during conversion take the minimum across all active geometries. */
    /* (a) 4+2 -> 4+3 in REENCODE: 7 healthy stripe positions -> min(4+3 margin 3, 4+2 margin 2) == 2. */
    struct cluster_copy_vol c43 = {.number = 10, .redundancy = META_RED_EC, .ec_k = 4, .ec_m = 3, .nstripe = 7,
                                   .nrep = 4, .nisr = 4, .stripe_version = 2};
    for (uint32_t i = 0; i < 7; i++)
        c43.stripe[i] = i + 1;
    c43.conv.phase = META_CONV_REENCODE;
    c43.conv.orig_redundancy = META_RED_EC;
    c43.conv.orig_k = 4;
    c43.conv.orig_m = 2;
    margins_of(&cp, &c43, NULL, 0, false, mut, &m);
    CHECK(m.settled == 2 && m.tier == MARGIN_TIER_OK && m.ec_m == 2,
          "4+2->4+3 REENCODE healthy: settled %d tier %s ec_m %u", m.settled, margin_tier_name(m.tier), m.ec_m);
    /* Node 1 down (in both 4+2 and 4+3): min(2, 1) == 1. */
    members[0].state = META_DOWN;
    margins_of(&cp, &c43, NULL, 0, false, mut, &m);
    CHECK(m.settled == 1 && m.tier == MARGIN_TIER_OK && m.ec_m == 2,
          "4+2->4+3 REENCODE node 1 down: settled %d tier %s ec_m %u", m.settled, margin_tier_name(m.tier), m.ec_m);
    /* Nodes 1, 2, 3 down: 4+3 still has 4/7 (margin 0), but old 4+2 has only 3/6 -> settled -1, UNAVAILABLE! */
    members[1].state = members[2].state = META_DOWN;
    margins_of(&cp, &c43, NULL, 0, false, mut, &m);
    CHECK(m.settled == -1 && m.tier == MARGIN_TIER_UNAVAILABLE && m.ec_m == 2,
          "4+2->4+3 REENCODE 3 down: settled %d tier %s ec_m %u", m.settled, margin_tier_name(m.tier), m.ec_m);
    members_up();
    /* (b) 4+2 -> replicas=3 in REENCODE (unsettling): redundancy is REPLICAS, but orig 4+2 still active -> margin 2, ec_m 2. */
    struct cluster_copy_vol c2r = {.number = 11, .redundancy = META_RED_REPLICAS, .nstripe = 6, .nrep = 3, .nisr = 3,
                                   .stripe_version = 2};
    for (uint32_t i = 0; i < 6; i++)
        c2r.stripe[i] = i + 1;
    c2r.conv.phase = META_CONV_REENCODE;
    c2r.conv.orig_redundancy = META_RED_EC;
    c2r.conv.orig_k = 4;
    c2r.conv.orig_m = 2;
    margins_of(&cp, &c2r, NULL, 0, false, mut, &m);
    CHECK(m.settled == 2 && m.tier == MARGIN_TIER_OK && m.ec_m == 2,
          "4+2->replicas REENCODE healthy: settled %d tier %s ec_m %u", m.settled, margin_tier_name(m.tier), m.ec_m);
    members[0].state = META_DOWN;
    margins_of(&cp, &c2r, NULL, 0, false, mut, &m);
    CHECK(m.settled == 1 && m.tier == MARGIN_TIER_OK && m.ec_m == 2,
          "4+2->replicas REENCODE 1 down: settled %d tier %s ec_m %u", m.settled, margin_tier_name(m.tier), m.ec_m);
    members_up();
    /* (c) Cancelled REENCODE leaves mixed_redundancy EC 4+2 alongside 4+3: settled margin & ec_m stay min(3, 2) == 2. */
    c43.conv.phase = META_CONV_NONE;
    c43.mixed_redundancy = META_RED_EC;
    c43.mixed_k = 4;
    c43.mixed_m = 2;
    margins_of(&cp, &c43, NULL, 0, false, mut, &m);
    CHECK(m.settled == 2 && m.tier == MARGIN_TIER_OK && m.ec_m == 2,
          "cancelled REENCODE mixed 4+2/4+3: settled %d tier %s ec_m %u", m.settled, margin_tier_name(m.tier), m.ec_m);
    /* Cancelled REENCODE on a replicas volume with leftover mixed_redundancy EC 4+2 still reports ec_m == 2. */
    c2r.conv.phase = META_CONV_NONE;
    c2r.mixed_redundancy = META_RED_EC;
    c2r.mixed_k = 4;
    c2r.mixed_m = 2;
    margins_of(&cp, &c2r, NULL, 0, false, mut, &m);
    CHECK(m.settled == 2 && m.tier == MARGIN_TIER_OK && m.ec_m == 2,
          "cancelled REENCODE replicas+mixed 4+2: settled %d tier %s ec_m %u", m.settled, margin_tier_name(m.tier),
          m.ec_m);
    /* Pure EC 4+3 with no conversion or mixed state reports ec_m == 3. */
    c43.mixed_redundancy = META_RED_REPLICAS;
    c43.mixed_k = 0;
    c43.mixed_m = 0;
    margins_of(&cp, &c43, NULL, 0, false, mut, &m);
    CHECK(m.settled == 3 && m.tier == MARGIN_TIER_OK && m.ec_m == 3,
          "steady 4+3: settled %d tier %s ec_m %u", m.settled, margin_tier_name(m.tier), m.ec_m);

    /* Store-level health on UP members (r8o-margins-followups): an UP member whose chunk disk is DOWN or all
     * chunk disks DESTROYED reduces settled_margin / marks tier=lost even while the member heartbeats UP. */
    {
        members_up();
        struct cluster_copy_vol vd = ec42();
        for (uint32_t i = 0; i < 6; i++) {
            members[i].ndisks = 2;
            members[i].disks[0] = (struct meta_disk){.disk_class = META_DISK_NVME, .uses = META_DISK_USE_LOG,
                                                     .state = META_STORE_UP};
            members[i].disks[1] = (struct meta_disk){.disk_class = META_DISK_HDD, .uses = META_DISK_USE_CHUNK,
                                                     .state = META_STORE_UP};
        }
        margins_of(&cp, &vd, NULL, 0, false, mut, &m);
        CHECK(m.settled == 2 && m.tier == MARGIN_TIER_OK && m.present == 6,
              "all chunk disks UP: settled %d tier %s present %u", m.settled, margin_tier_name(m.tier), m.present);
        /* One member's chunk disk goes DOWN while member stays UP -> margin drops from 2 to 1. */
        members[0].disks[1].state = META_STORE_DOWN;
        margins_of(&cp, &vd, NULL, 0, false, mut, &m);
        CHECK(m.settled == 1 && m.tier == MARGIN_TIER_OK && m.away == 1,
              "1 chunk disk DOWN: settled %d tier %s away %u", m.settled, margin_tier_name(m.tier), m.away);
        /* Three members lose their only chunk disk to DESTROYED while members stay UP -> tier=lost. */
        members[0].disks[1].state = META_STORE_DESTROYED;
        members[1].disks[1].state = META_STORE_DESTROYED;
        members[2].disks[1].state = META_STORE_DESTROYED;
        margins_of(&cp, &vd, NULL, 0, false, mut, &m);
        CHECK(m.tier == MARGIN_TIER_LOST && m.destroyed == 3 && m.settled == -1,
              "3 chunk disks DESTROYED on UP nodes: tier %s dest %u settled %d",
              margin_tier_name(m.tier), m.destroyed, m.settled);
        /* A member with 2 HDDs where one is OUT (rebuilt onto the UP sibling) still counts present. */
        members_up();
        members[0].ndisks = 2;
        members[0].disks[0] = (struct meta_disk){.disk_class = META_DISK_HDD, .uses = META_DISK_USE_CHUNK,
                                                 .state = META_STORE_OUT};
        members[0].disks[1] = (struct meta_disk){.disk_class = META_DISK_HDD, .uses = META_DISK_USE_CHUNK,
                                                 .state = META_STORE_UP};
        margins_of(&cp, &vd, NULL, 0, false, mut, &m);
        CHECK(m.settled == 2 && m.tier == MARGIN_TIER_OK,
              "sibling HDD UP after OUT: settled %d tier %s", m.settled, margin_tier_name(m.tier));
        /* If the sibling HDD is actively DOWN (not yet OUT), that position counts away. */
        members[0].disks[0].state = META_STORE_DOWN;
        margins_of(&cp, &vd, NULL, 0, false, mut, &m);
        CHECK(m.settled == 1 && m.tier == MARGIN_TIER_OK && m.away == 1,
              "1 of 2 HDDs actively DOWN: settled %d tier %s away %u", m.settled, margin_tier_name(m.tier), m.away);
        members_up();
    }

    CHECK(strcmp(margin_tier_name(MARGIN_TIER_LOST), "lost") == 0 && strcmp(margin_tier_name(99), "?") == 0,
          "tier names");
    CHECK(margin_mutant_parse(NULL) == 0 && margin_mutant_parse("") == 0 && margin_mutant_parse("nosuch") == -1,
          "mutant names");

    /* jepsen: DIVERGED and LOST are failed for good, an outage still being handled is not */
    CHECK(outage_entry_failed(TSDB_HEALTH_UNAVAILABLE, TSDB_WHY_DIVERGED), "DIVERGED not failed");
    CHECK(outage_entry_failed(TSDB_HEALTH_UNAVAILABLE, TSDB_WHY_LOST), "LOST not failed");
    CHECK(outage_entry_failed(TSDB_HEALTH_DEGRADED, TSDB_WHY_LOST), "LOST of a degraded volume not failed");
    CHECK(!outage_entry_failed(TSDB_HEALTH_UNAVAILABLE, TSDB_WHY_NFS_DOWN), "NFS_DOWN failed");
    CHECK(!outage_entry_failed(TSDB_HEALTH_UNAVAILABLE, TSDB_WHY_RECOVERING), "RECOVERING failed");
    CHECK(!outage_entry_failed(TSDB_HEALTH_AVAILABLE, TSDB_WHY_NONE), "an available volume failed");

    if (fails) {
        fprintf(stderr, "test_margins: %d checks failed\n", fails);
        return 1;
    }
    printf("test_margins: ok\n");
    return 0;
}
