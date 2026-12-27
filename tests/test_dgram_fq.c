// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 mp0rta and mqvpn contributors

/*
 * test_dgram_fq.c — unit tests for the per-flow DATAGRAM fair queue.
 */

/* Keep assert() live even in Release builds (CI-checked). */
#undef NDEBUG
#include <assert.h>

#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#include "dgram_fq.h"

static int g_run = 0;
#define RUN(fn)                  \
    do {                         \
        printf("  %-40s ", #fn); \
        fn();                    \
        g_run++;                 \
        printf("PASS\n");        \
    } while (0)

/* A packet is 100 bytes: [flow id][sequence in that flow][fill]. */
#define PKT 100

static void
mk(uint8_t *p, uint8_t flow, uint8_t seq)
{
    memset(p, 0xab, PKT);
    p[0] = flow;
    p[1] = seq;
}

static void
put(mqvpn_dgram_fq_t *q, uint8_t flow, uint8_t seq)
{
    uint8_t p[PKT];
    mk(p, flow, seq);
    mqvpn_dgram_fq_enqueue(q, 0, flow, 1000u + flow, 0, p, PKT);
}

/* Records what was sent; refuses (AGAIN) once `budget` sends were taken,
 * and fails for good every packet whose sequence is `fail_seq`. */
typedef struct {
    uint8_t flow[256], seq[256];
    uint32_t hash[256];
    int n;
    int budget;
    int fail_seq;
} sink_t;

static int
sink_send(void *ctx, uint32_t flow_hash, size_t stamp_off, uint8_t *frame, size_t len)
{
    sink_t *s = ctx;
    (void)stamp_off;
    assert(len == PKT);
    if (s->budget >= 0 && s->n >= s->budget) return MQVPN_DGRAM_FQ_AGAIN;
    if (frame[1] == s->fail_seq) return -1;
    s->flow[s->n] = frame[0];
    s->seq[s->n] = frame[1];
    s->hash[s->n] = flow_hash;
    s->n++;
    return 0;
}

static void
sink_init(sink_t *s)
{
    memset(s, 0, sizeof(*s));
    s->budget = -1;
    s->fail_seq = -1;
}

static void
test_empty(void)
{
    mqvpn_dgram_fq_t *q = mqvpn_dgram_fq_new(10 * PKT, 0, PKT);
    assert(q);
    sink_t s;
    sink_init(&s);
    assert(mqvpn_dgram_fq_empty(q));
    assert(mqvpn_dgram_fq_drain(q, 0, sink_send, &s) == 0);
    assert(s.n == 0);
    mqvpn_dgram_fq_free(q);
}

static void
test_fifo_within_flow(void)
{
    mqvpn_dgram_fq_t *q = mqvpn_dgram_fq_new(10 * PKT, 0, PKT);
    for (int i = 0; i < 5; i++)
        put(q, 7, (uint8_t)i);
    assert(mqvpn_dgram_fq_packets(q) == 5);
    assert(mqvpn_dgram_fq_bytes(q) == 5 * PKT);
    sink_t s;
    sink_init(&s);
    assert(mqvpn_dgram_fq_drain(q, 0, sink_send, &s) == 5);
    for (int i = 0; i < 5; i++) {
        assert(s.flow[i] == 7 && s.seq[i] == i);
        assert(s.hash[i] == 1007); /* the hint, not the queue key */
    }
    assert(mqvpn_dgram_fq_empty(q));
    mqvpn_dgram_fq_free(q);
}

/* A big flow queued first does not make a later small flow wait for it:
 * with a one-packet quantum the two alternate. */
static void
test_round_robin(void)
{
    mqvpn_dgram_fq_t *q = mqvpn_dgram_fq_new(100 * PKT, 0, PKT);
    for (int i = 0; i < 10; i++)
        put(q, 1, (uint8_t)i);
    put(q, 2, 0);
    put(q, 2, 1);
    sink_t s;
    sink_init(&s);
    assert(mqvpn_dgram_fq_drain(q, 0, sink_send, &s) == 12);
    /* 1/0, 2/0, 1/1, 2/1, then the rest of flow 1 in order */
    assert(s.flow[0] == 1 && s.seq[0] == 0);
    assert(s.flow[1] == 2 && s.seq[1] == 0);
    assert(s.flow[2] == 1 && s.seq[2] == 1);
    assert(s.flow[3] == 2 && s.seq[3] == 1);
    for (int i = 4; i < 12; i++)
        assert(s.flow[i] == 1 && s.seq[i] == i - 2);
    mqvpn_dgram_fq_free(q);
}

/* Over the limit, the flow holding the most bytes loses its oldest packets;
 * the small flow keeps its packet. */
static void
test_drop_from_fattest(void)
{
    mqvpn_dgram_fq_t *q = mqvpn_dgram_fq_new(10 * PKT, 0, PKT);
    put(q, 2, 0);
    int dropped = 0;
    for (int i = 0; i < 20; i++) {
        uint8_t p[PKT];
        mk(p, 1, (uint8_t)i);
        dropped += mqvpn_dgram_fq_enqueue(q, 0, 1, 1001, 0, p, PKT);
    }
    assert(dropped == 11);
    assert(mqvpn_dgram_fq_dropped(q) == 11);
    assert(mqvpn_dgram_fq_bytes(q) == 10 * PKT);
    sink_t s;
    sink_init(&s);
    assert(mqvpn_dgram_fq_drain(q, 0, sink_send, &s) == 10);
    int small = 0;
    for (int i = 0; i < s.n; i++) {
        if (s.flow[i] == 2) small++;
        /* flow 1 lost its oldest: what is left is the newest nine, in order */
        if (s.flow[i] == 1) assert(s.seq[i] >= 11);
    }
    assert(small == 1);
    mqvpn_dgram_fq_free(q);
}

/* A send that drains the same queue again (xquic calling dgram_write_notify
 * inside a datagram send) must not send the held head packet twice or pop
 * a packet nobody sent: the nested drain is a no-op, the outer one goes on. */
typedef struct {
    sink_t sink;
    mqvpn_dgram_fq_t *q;
    size_t nested;
} reenter_t;

static int
reenter_send(void *ctx, uint32_t flow_hash, size_t stamp_off, uint8_t *frame, size_t len)
{
    reenter_t *r = ctx;
    int rc = sink_send(&r->sink, flow_hash, stamp_off, frame, len);
    r->nested += mqvpn_dgram_fq_drain(r->q, 0, reenter_send, r);
    return rc;
}

static void
test_reentrant_drain(void)
{
    mqvpn_dgram_fq_t *q = mqvpn_dgram_fq_new(100 * PKT, 0, PKT);
    for (int i = 0; i < 3; i++)
        put(q, 1, (uint8_t)i);
    put(q, 2, 0);
    reenter_t r;
    sink_init(&r.sink);
    r.q = q;
    r.nested = 0;
    assert(mqvpn_dgram_fq_drain(q, 0, reenter_send, &r) == 4);
    assert(r.nested == 0);
    assert(r.sink.n == 4);
    int seen1 = 0;
    for (int i = 0; i < r.sink.n; i++)
        if (r.sink.flow[i] == 1) assert(r.sink.seq[i] == seen1++);
    assert(seen1 == 3);
    assert(mqvpn_dgram_fq_empty(q));
    assert(mqvpn_dgram_fq_dropped(q) == 0);
    /* the flag is clear again: a later drain works */
    put(q, 1, 9);
    sink_init(&r.sink);
    assert(mqvpn_dgram_fq_drain(q, 0, sink_send, &r.sink) == 1);
    mqvpn_dgram_fq_free(q);
}

/* AGAIN stops the drain and keeps the packet; the next drain resumes with it. */
static void
test_again_keeps_packet(void)
{
    mqvpn_dgram_fq_t *q = mqvpn_dgram_fq_new(10 * PKT, 0, PKT);
    for (int i = 0; i < 4; i++)
        put(q, 3, (uint8_t)i);
    sink_t s;
    sink_init(&s);
    s.budget = 2;
    assert(mqvpn_dgram_fq_drain(q, 0, sink_send, &s) == 2);
    assert(mqvpn_dgram_fq_packets(q) == 2);
    s.budget = -1;
    assert(mqvpn_dgram_fq_drain(q, 0, sink_send, &s) == 2);
    for (int i = 0; i < 4; i++)
        assert(s.seq[i] == i);
    assert(mqvpn_dgram_fq_dropped(q) == 0);
    mqvpn_dgram_fq_free(q);
}

/* A send that fails for good drops that packet and goes on. */
static void
test_failed_send_drops(void)
{
    mqvpn_dgram_fq_t *q = mqvpn_dgram_fq_new(10 * PKT, 0, PKT);
    for (int i = 0; i < 3; i++)
        put(q, 4, (uint8_t)i);
    sink_t s;
    sink_init(&s);
    s.fail_seq = 1;
    assert(mqvpn_dgram_fq_drain(q, 0, sink_send, &s) == 2);
    assert(s.seq[0] == 0 && s.seq[1] == 2);
    assert(mqvpn_dgram_fq_dropped(q) == 1);
    assert(mqvpn_dgram_fq_empty(q));
    mqvpn_dgram_fq_free(q);
}

/* A flow that empties and comes back is served again. */
static void
test_flow_returns(void)
{
    mqvpn_dgram_fq_t *q = mqvpn_dgram_fq_new(10 * PKT, 0, PKT);
    sink_t s;
    sink_init(&s);
    put(q, 5, 0);
    assert(mqvpn_dgram_fq_drain(q, 0, sink_send, &s) == 1);
    put(q, 5, 1);
    put(q, 6, 0);
    assert(mqvpn_dgram_fq_drain(q, 0, sink_send, &s) == 2);
    assert(s.flow[1] == 5 && s.seq[1] == 1);
    assert(s.flow[2] == 6);
    mqvpn_dgram_fq_free(q);
}

/* Flows with one xquic hint (UDP and ICMP without wlb_udp_pin) still get a
 * queue each when their keys differ. */
static void
test_key_not_hint(void)
{
    mqvpn_dgram_fq_t *q = mqvpn_dgram_fq_new(100 * PKT, 0, PKT);
    uint8_t p[PKT];
    for (int i = 0; i < 6; i++) {
        mk(p, 1, (uint8_t)i);
        mqvpn_dgram_fq_enqueue(q, 0, 11, 99, 0, p, PKT);
    }
    mk(p, 2, 0);
    mqvpn_dgram_fq_enqueue(q, 0, 12, 99, 0, p, PKT);
    sink_t s;
    sink_init(&s);
    assert(mqvpn_dgram_fq_drain(q, 0, sink_send, &s) == 7);
    assert(s.flow[1] == 2); /* second out, not last */
    assert(s.hash[1] == 99);
    mqvpn_dgram_fq_free(q);
}

/* Takes no packet of the flows in `held`. */
typedef struct {
    sink_t s;
    unsigned held;
    int tries;
} flow_sink_t;

static int
flow_sink_send(void *ctx, uint32_t flow_hash, size_t stamp_off, uint8_t *frame,
               size_t len)
{
    flow_sink_t *f = ctx;
    f->tries++;
    if (f->held & (1u << frame[0])) return MQVPN_DGRAM_FQ_FLOW_AGAIN;
    return sink_send(&f->s, flow_hash, stamp_off, frame, len);
}

/* A flow that cannot be sent now does not hold up the others, is tried once
 * per drain, keeps its order, and gets its turn when it can go. */
static void
test_flow_again(void)
{
    mqvpn_dgram_fq_t *q = mqvpn_dgram_fq_new(100 * PKT, 0, PKT);
    flow_sink_t f = {.held = 1u << 1 | 1u << 3};
    sink_init(&f.s);
    assert(!mqvpn_dgram_fq_flow_waiting(q, 1) && !mqvpn_dgram_fq_flow_waiting(NULL, 1));
    for (int i = 0; i < 3; i++)
        for (int fl = 1; fl <= 3; fl++)
            put(q, (uint8_t)fl, (uint8_t)i);

    assert(mqvpn_dgram_fq_drain(q, 0, flow_sink_send, &f) == 3);
    assert(f.tries == 5);
    for (int i = 0; i < 3; i++)
        assert(f.s.flow[i] == 2 && f.s.seq[i] == i);
    assert(mqvpn_dgram_fq_flow_waiting(q, 1) && mqvpn_dgram_fq_flow_waiting(q, 3));
    assert(!mqvpn_dgram_fq_flow_waiting(q, 2));

    /* all held: nothing sent, nothing lost */
    assert(mqvpn_dgram_fq_drain(q, 0, flow_sink_send, &f) == 0);
    assert(mqvpn_dgram_fq_packets(q) == 6 && mqvpn_dgram_fq_dropped(q) == 0);

    put(q, 4, 0);
    f.held = 0;
    assert(mqvpn_dgram_fq_drain(q, 0, flow_sink_send, &f) == 7);
    assert(f.s.flow[3] == 1 && f.s.flow[4] == 3); /* before the newcomer */
    int next[5] = {0, 0, 0, 0, 0};
    for (int i = 3; i < 10; i++)
        assert(f.s.seq[i] == next[f.s.flow[i]]++);
    assert(mqvpn_dgram_fq_empty(q));

    /* AGAIN with a flow held: both stay queued */
    put(q, 1, 0);
    put(q, 2, 0);
    f.held = 1u << 1;
    f.s.budget = f.s.n;
    assert(mqvpn_dgram_fq_drain(q, 0, flow_sink_send, &f) == 0);
    f.held = 0;
    f.s.budget = -1;
    assert(mqvpn_dgram_fq_drain(q, 0, flow_sink_send, &f) == 2);
    mqvpn_dgram_fq_free(q);
}

/* 200 packets of a flow over 200 ms, `drops` of them dropped by the queue.
 * Returns the answer for the last one. */
static int
loss_window(mqvpn_dgram_fq_t *q, uint8_t flow, int drops, uint64_t *now)
{
    int r = 0;
    for (int i = 0; i < 200; i++) {
        *now += 1005;
        r = mqvpn_dgram_fq_unresponsive(q, flow, *now);
        /* a queue of one packet: each further one drops the one before */
        if (i <= drops) put(q, flow, (uint8_t)i);
    }
    sink_t s;
    sink_init(&s);
    mqvpn_dgram_fq_drain(q, 0, sink_send, &s);
    return r;
}

/* Only a flow that keeps losing packets counts as unresponsive, not one that
 * slows down after a loss, and not for longer than it sends. */
static void
test_unresponsive(void)
{
    uint64_t now = 1000000;
    assert(mqvpn_dgram_fq_unresponsive(NULL, 1, now) == 0);

    mqvpn_dgram_fq_t *q = mqvpn_dgram_fq_new(PKT, 0, PKT);
    for (int i = 0; i < 4; i++)
        assert(loss_window(q, 1, 40, &now) == 0);
    for (int i = 0; i < 3; i++)
        loss_window(q, 1, 40, &now);
    assert(mqvpn_dgram_fq_unresponsive(q, 1, now) == 1);
    assert(mqvpn_dgram_fq_unresponsive(q, 2, now) == 0);

    /* no loss any more: it is spread now, which is why */
    for (int i = 0; i < 10; i++)
        assert(loss_window(q, 1, 0, &now) == 1);
    now += 2000001;
    assert(mqvpn_dgram_fq_unresponsive(q, 1, now) == 0);

    /* loss in every other window, and loss below 5% */
    for (int i = 0; i < 20; i++)
        assert(loss_window(q, 3, i & 1 ? 40 : 0, &now) == 0);
    for (int i = 0; i < 20; i++)
        assert(loss_window(q, 4, 5, &now) == 0);
    mqvpn_dgram_fq_free(q);
}

/* A send that ends the tunnel frees the queue it is called from: nothing more
 * is sent, and nothing is read after the free (ASan checks). */
typedef struct {
    mqvpn_dgram_fq_t *q;
    int n, free_at, rc;
} freer_t;

static int
freer_send(void *ctx, uint32_t flow_hash, size_t stamp_off, uint8_t *frame, size_t len)
{
    freer_t *f = ctx;
    (void)flow_hash;
    (void)stamp_off;
    if (++f->n == f->free_at) {
        mqvpn_dgram_fq_free(f->q);
        memset(frame, 0, len); /* the packet being sent is still there */
        return f->rc;
    }
    return 0;
}

static void
test_free_during_drain(void)
{
    static const int rcs[] = {0, -1, MQVPN_DGRAM_FQ_AGAIN};
    for (int k = 0; k < 3; k++) {
        mqvpn_dgram_fq_t *q = mqvpn_dgram_fq_new(100 * PKT, 0, PKT);
        for (int i = 0; i < 6; i++)
            put(q, (uint8_t)(i % 2), (uint8_t)i);
        freer_t f = {.q = q, .free_at = 3, .rc = rcs[k]};
        assert(mqvpn_dgram_fq_drain(q, 0, freer_send, &f) == (size_t)(2 + (rcs[k] == 0)));
        assert(f.n == 3);
    }
}

/* stamp_off comes back with the packet, and what send wrote into the frame is
 * still there when it is offered again. */
static int
stamp_send(void *ctx, uint32_t flow_hash, size_t stamp_off, uint8_t *frame, size_t len)
{
    int *n = ctx;
    (void)flow_hash;
    (void)len;
    assert(stamp_off == 8);
    assert(frame[8] == (*n ? 0x5a : 0xab));
    frame[8] = 0x5a;
    return (*n)++ ? 0 : MQVPN_DGRAM_FQ_AGAIN;
}

static void
test_stamp_off_kept(void)
{
    mqvpn_dgram_fq_t *q = mqvpn_dgram_fq_new(10 * PKT, 0, PKT);
    uint8_t p[PKT];
    mk(p, 1, 0);
    mqvpn_dgram_fq_enqueue(q, 0, 1, 1, 8, p, PKT);
    int n = 0;
    assert(mqvpn_dgram_fq_drain(q, 0, stamp_send, &n) == 0);
    assert(mqvpn_dgram_fq_drain(q, 0, stamp_send, &n) == 1);
    mqvpn_dgram_fq_free(q);
}

/* Freeing a queue that still holds packets releases them (ASan checks). */
static void
test_free_nonempty(void)
{
    mqvpn_dgram_fq_t *q = mqvpn_dgram_fq_new(100 * PKT, 0, PKT);
    for (int i = 0; i < 30; i++)
        put(q, (uint8_t)(i % 3), (uint8_t)i);
    mqvpn_dgram_fq_free(q);
    mqvpn_dgram_fq_free(NULL);
}

/* Over max_wait, each packet queued drops the oldest packet of the flow holding
 * the most bytes, one per packet; a small flow keeps its packet (up to twice
 * max_wait, see test_stale_drain), and packets younger than max_wait are never
 * dropped. */
static void
test_wait_limit(void)
{
    mqvpn_dgram_fq_t *q = mqvpn_dgram_fq_new(100 * PKT, 1000, PKT);
    uint8_t p[PKT];
    mk(p, 2, 0);
    assert(mqvpn_dgram_fq_enqueue(q, 0, 2, 1002, 0, p, PKT) == 0);
    for (int i = 0; i < 5; i++) {
        mk(p, 1, (uint8_t)i);
        assert(mqvpn_dgram_fq_enqueue(q, (uint64_t)i * 200, 1, 1001, 0, p, PKT) == 0);
    }
    /* flow 1's head (queued at 0) is 2000 us old: one packet goes per packet */
    for (int i = 5; i < 8; i++) {
        mk(p, 1, (uint8_t)i);
        assert(mqvpn_dgram_fq_enqueue(q, 2000, 1, 1001, 0, p, PKT) == 1);
    }
    assert(mqvpn_dgram_fq_dropped(q) == 3);
    assert(mqvpn_dgram_fq_packets(q) == 6);
    sink_t s;
    sink_init(&s);
    assert(mqvpn_dgram_fq_drain(q, 2000, sink_send, &s) == 6);
    int small = 0;
    for (int i = 0; i < s.n; i++) {
        if (s.flow[i] == 2) small++;
        if (s.flow[i] == 1) assert(s.seq[i] >= 3);
    }
    assert(small == 1);
    mqvpn_dgram_fq_free(q);

    /* a queue that drains within max_wait keeps everything */
    q = mqvpn_dgram_fq_new(100 * PKT, 1000, PKT);
    for (int i = 0; i < 50; i++) {
        mk(p, 1, (uint8_t)i);
        assert(mqvpn_dgram_fq_enqueue(q, (uint64_t)i * 20, 1, 1001, 0, p, PKT) == 0);
    }
    assert(mqvpn_dgram_fq_dropped(q) == 0);
    mqvpn_dgram_fq_free(q);
}

/* After a stall with nothing queued behind it, a drain drops what waited
 * longer than twice max_wait instead of sending it, in every flow, and sends
 * the rest. */
static void
test_stale_drain(void)
{
    mqvpn_dgram_fq_t *q = mqvpn_dgram_fq_new(100 * PKT, 1000, PKT);
    uint8_t p[PKT];
    for (int i = 0; i < 5; i++) {
        mk(p, 1, (uint8_t)i);
        assert(mqvpn_dgram_fq_enqueue(q, (uint64_t)i * 100, 1, 1001, 0, p, PKT) == 0);
    }
    mk(p, 2, 0);
    assert(mqvpn_dgram_fq_enqueue(q, 900, 2, 1002, 0, p, PKT) == 0);

    /* the paths stall: nothing goes, nothing is dropped */
    sink_t s;
    sink_init(&s);
    s.budget = 0;
    assert(mqvpn_dgram_fq_drain(q, 600, sink_send, &s) == 0);
    assert(mqvpn_dgram_fq_dropped(q) == 0);

    /* at 2200 flow 1's packets queued at 0..100 waited past 2000, 200..400
     * did not; flow 2's waited 1300 */
    sink_init(&s);
    assert(mqvpn_dgram_fq_drain(q, 2200, sink_send, &s) == 4);
    assert(mqvpn_dgram_fq_dropped(q) == 2);
    assert(mqvpn_dgram_fq_empty(q));
    int small = 0;
    for (int i = 0; i < s.n; i++) {
        if (s.flow[i] == 2) small++;
        if (s.flow[i] == 1) assert(s.seq[i] >= 2);
    }
    assert(small == 1);
    mqvpn_dgram_fq_free(q);

    /* no wait limit: nothing is ever too old */
    q = mqvpn_dgram_fq_new(100 * PKT, 0, PKT);
    put(q, 1, 0);
    sink_init(&s);
    assert(mqvpn_dgram_fq_drain(q, 1000000, sink_send, &s) == 1);
    assert(mqvpn_dgram_fq_dropped(q) == 0);
    mqvpn_dgram_fq_free(q);
}

int
main(void)
{
    printf("test_dgram_fq:\n");
    RUN(test_empty);
    RUN(test_fifo_within_flow);
    RUN(test_round_robin);
    RUN(test_drop_from_fattest);
    RUN(test_wait_limit);
    RUN(test_stale_drain);
    RUN(test_again_keeps_packet);
    RUN(test_failed_send_drops);
    RUN(test_flow_returns);
    RUN(test_key_not_hint);
    RUN(test_unresponsive);
    RUN(test_flow_again);
    RUN(test_free_nonempty);
    RUN(test_reentrant_drain);
    RUN(test_free_during_drain);
    RUN(test_stamp_off_kept);
    printf("%d tests passed\n", g_run);
    return 0;
}
