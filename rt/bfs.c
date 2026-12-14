#define _GNU_SOURCE
#include "tlac.h"
#include <stdlib.h>
#include <string.h>
#include <sys/mman.h>
#include <time.h>
#include <pthread.h>
#include <stdatomic.h>
#include <unistd.h>
#include <signal.h>
#include <errno.h>
#include <sys/wait.h>
#include <setjmp.h>
#include <fcntl.h>
#include <poll.h>
#ifdef __linux__
#include <sys/prctl.h>
#endif

#define NV (tl_spec.nvars)
#define NS (tl_spec.nslots)
#define NW (tl_spec.nwords)
#define LIVE (tl_spec.glive != NULL)
static int NT;
static uint32_t *states;
static uint32_t *parent;
static V *views;
static _Atomic uint64_t nalloc __attribute__((aligned(64)));
static uint64_t lvl_lo, lvl_hi;
static _Atomic uint64_t next_ix __attribute__((aligned(64)));
static int done;
static volatile sig_atomic_t term;
static pthread_barrier_t bar;
static struct timespec t0;
static double last_progress;
#define NSHARD 2048u
static uint64_t lvl_chunk;
typedef struct { uint64_t cap; _Atomic uint8_t *fp; _Atomic uint32_t tab[]; } vtab_t;
typedef struct { atomic_int lk; uint64_t cnt; } __attribute__((aligned(64))) shard_t;
static _Atomic(vtab_t *) vtabs[NSHARD];
static shard_t shards[NSHARD];
typedef struct { uint64_t gen, nnew; } __attribute__((aligned(64))) tstat_t;
static tstat_t *tstat;
static __thread int tid;
static __thread uint64_t ch_cur, ch_end;
static uint64_t CHUNK_IX;
#define HOLE 0xFFFFFFFEu
#define BK 64
#define RFLT_N 2048u
#define RFLT_M (RFLT_N - 1u)
#define RFLT4_N 1024u
#define RFLT4_M (RFLT4_N - 1u)
static int BATCH;
static __thread uint32_t *bw, *bpr, *bact, bn, vact, trunc_act;
static __thread uint64_t *bh;
static __thread uint32_t *rflt1;
static __thread uint64_t *rflt2;
static __thread uint32_t *rflt4;
static __thread uint64_t rflt_v[RFLT_N / 64u];
static __thread int rflt_on;
static __thread uint64_t head_ix;
static __thread uint64_t cur_succ;
static __thread int in_search, dsearch;
static __thread int no_trunc;
static __thread uint64_t trunc_ix = UINT64_MAX;
static int SW, ES, GSP, GAP;
static uint64_t ninit, *sbits, *eix;
typedef struct { uint32_t *p; uint64_t n, cap; } elog_t;
static elog_t *elogs;
static __thread uint64_t cur_rec;
static _Atomic uint64_t *ipend;
static __thread uint32_t *nsuc;
static __thread uint64_t nsn, nscap;
static void live_init(uint64_t ix, V *s);
static void npush(uint64_t j);
static int ALL_TYPED;
static int *untyped_ix;
static int n_untyped;
#define NONE 0xFFFFFFFFu
typedef struct { _Atomic uint64_t best; int64_t ref; } max_t;
static max_t *mx;
static int NMAX, NAMAX, mxdone;
static int max_topk = 1;
static const char *max_json_path;
static int64_t *mx_lim;
static uint8_t *mx_has_lim;
static int64_t *amx_lim;
static uint8_t *amx_has_lim;
static int64_t *amx_act_lim;
static uint8_t *amx_act_has_lim;
typedef struct { int64_t val; int64_t from_ix; int32_t act_id; uint32_t act_seq; uint64_t dlvl; V *to_box; } amx_ent_t;
typedef struct { _Atomic int64_t min_topk; int n; amx_ent_t *top; } amx_metric_t;
typedef struct { _Atomic int64_t best_v; int has; amx_ent_t best; } amx_act_best_t;
typedef struct { uint64_t count; int64_t sum; } amx_act_tstat_t;
static amx_metric_t *amx;
static amx_act_best_t *amx_act;
static amx_act_tstat_t **amx_tstat;
static int budget_violated;
static char budget_msg[256];
static void (*wgraph_json_hook)(FILE *f);
static int WGRAPH;
typedef struct { uint32_t from, to; int32_t act_id; int32_t w_b, w_c, w_cost, w_m; } wedge_t;
typedef struct { wedge_t *p; uint64_t n, cap; } __attribute__((aligned(64))) welog_t;
static welog_t *welogs;
static int64_t *wg_rbuf;
static int wg_burst_k, wg_burst_m = -1, wg_burst_has_lim;
static int64_t wg_burst_lim;
static int wg_cycle_on, wg_cycle_m = -1, wg_cycle_cost_m = -1, wg_cycle_has_lim;
static double wg_cycle_lim;
static int wg_macro_on, wg_macro_m = -1, wg_macro_has_lim;
static int64_t wg_macro_lim;
static uint8_t *wg_ext_act;
static int wg_nact;
static int wg_b_has, wg_b_exc;
static int64_t wg_b_val;
static uint32_t wg_b_start;
static wedge_t *wg_b_steps;
static int wg_c_has, wg_c_unb, wg_c_exc;
static int64_t wg_c_num, wg_c_den;
static uint32_t wg_c_start;
static wedge_t *wg_c_steps;
static size_t wg_c_len;
static int wg_m_has, wg_m_unb, wg_m_exc;
static int64_t wg_m_val;
static uint32_t wg_m_start;
static wedge_t *wg_m_steps;
static size_t wg_m_len, wg_m_cyc_start;
static int wg_m_has_cyc;
static void wgraph_init(void);
static void wgraph_record(uint32_t from, uint32_t to, int aid, const int64_t *r);
static void wgraph_analyze(void);
static void wgraph_print(void);
static volatile sig_atomic_t bfsdone;
static atomic_int mxlk;
static FILE *ofp;
static pid_t opid;
static double orate;
static int odone;
static atomic_int halt;
static __thread int ocap;
static int DISK, dtl;
static uint64_t dshow, dqueue;
static __thread int dimm, dprobe;
static void dprint_trace(int64_t last, const V *extra);
static void dprint_trace_act(int64_t last, uint64_t dlvl, const V *extra_box, const char *act);
static void json_trace_disk(FILE *f, int64_t last, uint64_t dlvl, const V *extra_box, const char *act);
static void dmax_print(void);
static void dmax_json(FILE *f);
static void disk_emit(V *s0, V *s1, int chk);
static void ddead(void);
static void dfinish(void);
static __thread const uint64_t *rlate;
static __thread uint32_t rnlate;
static __thread unsigned char rseen[BK];
static __thread int init_replaying;
static int act_trunc(int64_t from, const V *to);
static __thread jmp_buf rjb;
static __thread uint8_t *dun;
static __thread uint64_t dunn, dk;
static const uint32_t *dreplay_prep(uint64_t p);
static const uint32_t *dread_state(uint64_t p);
static void dseg_event(void);
static void replay_emit(V *s0, V *s1, int chk);
static void ap_emit(V *s1, int chk);
static inline int cons_ph(V *s1);
static inline int acons_ph(V *s0, V *s1);
static __thread sigjmp_buf so_jb;
static __thread int so_armed;
static void oracle_abort(void);
#ifdef TLAC_ORACLE
static void oracle_check_pack(const V *s, const uint32_t *w);
static void oracle_check_canon_pack(const V *ps, const uint32_t *w);
#endif

#if defined(TLAC_STATS) || defined(TLAC_DUMP_DOT) || defined(TLAC_WORK)
__thread int tl_act_id = -1;
#endif

#ifdef TLAC_STATS
static void unpack(const uint32_t *w, V *s);
#define OBS_NSHARD 256u
typedef struct {
  uint32_t u;
  uint32_t v;
  int act_id;
} obs_edge_t;
typedef struct {
  atomic_int lk;
  uint32_t cap;
  uint32_t cnt;
  uint32_t kcap;
  uint8_t *fp;
  uint32_t *slot;
  V *keys;
} __attribute__((aligned(64))) obs_shard_t;
typedef struct {
  uint64_t *hits;
  uint64_t *edges;
  uint64_t *pairs;
  uint64_t *nondet;
  uint64_t *max_branch;
  uint64_t expanded;
  uint64_t total_edges;
  uint64_t max_out_degree;
  obs_edge_t *obs_edges;
  size_t obs_en;
  size_t obs_ecap;
} __attribute__((aligned(64))) act_tstat_t;
typedef struct {
  int act_id;
  uint64_t h;
  uint32_t w_off;
} st_edge_t;
static act_tstat_t *act_tstat;
static int obs_mode;
static int obs_n;
static int *obs_idx;
static obs_shard_t *obs_shards;
static __thread st_edge_t *st_ebuf;
static __thread uint32_t *st_wbuf;
static __thread size_t st_en, st_ecap;
static __thread const uint32_t *st_sort_w;
static __thread uint32_t st_sort_nw;
static __thread uint32_t *st_ovbuf;
static __thread size_t st_ovcap;

static inline void obs_lock(atomic_int *l) {
  for (;;) {
    if (!atomic_exchange_explicit(l, 1, memory_order_acquire)) return;
    while (atomic_load_explicit(l, memory_order_relaxed)) {
#if defined(__x86_64__) || defined(__i386__)
      __builtin_ia32_pause();
#elif defined(__aarch64__)
      __asm__ __volatile__("yield");
#endif
    }
  }
}

static inline void obs_unlock(atomic_int *l) {
  atomic_store_explicit(l, 0, memory_order_release);
}

static inline uint64_t obs_hash(const V *pv, int n) {
  uint64_t h = 0x84222325cbf29ce4ull;
  int i = 0;
  for (; i + 1 < n; i += 2) {
    uint64_t w = (uint64_t)pv[i] | ((uint64_t)pv[i + 1] << 32);
    h = (h ^ w) * 0x9e3779b97f4a7c15ull;
    h ^= h >> 31;
  }
  if (i < n) {
    h = (h ^ pv[i]) * 0x9e3779b97f4a7c15ull;
    h ^= h >> 31;
  }
  h ^= h >> 33;
  h *= 0xff51afd7ed558ccdull;
  h ^= h >> 33;
  h *= 0xc4ceb9fe1a85ec53ull;
  return h ^ (h >> 33);
}

static int obs_name_in_csv(const char *csv, const char *name) {
  size_t nlen = strlen(name);
  const char *p = csv;
  while (*p) {
    while (*p == ' ' || *p == '\t' || *p == ',') p++;
    if (!*p) break;
    const char *s = p;
    while (*p && *p != ',') p++;
    const char *e = p;
    while (e > s && (e[-1] == ' ' || e[-1] == '\t')) e--;
    if ((size_t)(e - s) == nlen && memcmp(s, name, nlen) == 0) return 1;
  }
  return 0;
}

static uint32_t obs_intern_slots(const V *s) {
  int sv = tl_transient;
  tl_transient = 0;
  V pv[obs_n];
  if (tl_spec.boxall) {
    V b[NV];
    tl_spec.boxall(s, b);
    for (int k = 0; k < obs_n; k++) pv[k] = tl_persist(v_norm(b[obs_idx[k]]));
  } else {
    for (int k = 0; k < obs_n; k++) pv[k] = tl_persist(v_norm(s[obs_idx[k]]));
  }
  tl_transient = sv;
  uint64_t h = obs_hash(pv, obs_n);
  uint32_t si = (uint32_t)((h >> 40) & (OBS_NSHARD - 1u));
  uint8_t f = (uint8_t)(0x80u | (h >> 57));
  obs_shard_t *sh = &obs_shards[si];
  obs_lock(&sh->lk);
  if (!sh->cap || (uint64_t)(sh->cnt + 1) * 5 > (uint64_t)sh->cap * 4) {
    uint32_t ncap = sh->cap ? sh->cap * 2 : 64u;
    uint8_t *nfp = calloc(ncap, 1);
    uint32_t *nslot = malloc((size_t)ncap * sizeof(uint32_t));
    if (!nfp || !nslot) { perror("malloc"); exit(75); }
    for (uint32_t i = 0; i < sh->cnt; i++) {
      uint64_t eh = obs_hash(sh->keys + (size_t)i * (size_t)obs_n, obs_n);
      uint8_t ef = (uint8_t)(0x80u | (eh >> 57));
      uint32_t j = (uint32_t)eh & (ncap - 1u);
      while (nfp[j]) j = (j + 1u) & (ncap - 1u);
      nfp[j] = ef;
      nslot[j] = i;
    }
    free(sh->fp);
    free(sh->slot);
    sh->fp = nfp;
    sh->slot = nslot;
    sh->cap = ncap;
  }
  uint32_t mask = sh->cap - 1u;
  uint32_t j = (uint32_t)h & mask;
  for (;;) {
    uint8_t x = sh->fp[j];
    if (!x) break;
    if (x == f) {
      uint32_t idx = sh->slot[j];
      if (memcmp(sh->keys + (size_t)idx * (size_t)obs_n, pv, (size_t)obs_n * sizeof(V)) == 0) {
        obs_unlock(&sh->lk);
        return (si << 24) | idx;
      }
    }
    j = (j + 1u) & mask;
  }
  if (sh->cnt >= (1u << 24)) { obs_unlock(&sh->lk); tl_fail(75 | TL_LOCAL, "obs state table full"); }
  if (sh->cnt == sh->kcap) {
    uint32_t nk = sh->kcap ? sh->kcap * 2 : 64u;
    sh->keys = realloc(sh->keys, (size_t)nk * (size_t)obs_n * sizeof(V));
    if (!sh->keys) { perror("realloc"); exit(75); }
    sh->kcap = nk;
  }
  uint32_t idx = sh->cnt++;
  memcpy(sh->keys + (size_t)idx * (size_t)obs_n, pv, (size_t)obs_n * sizeof(V));
  sh->slot[j] = idx;
  sh->fp[j] = f;
  obs_unlock(&sh->lk);
  return (si << 24) | idx;
}

static int obs_u32_qcmp(const void *pa, const void *pb) {
  uint32_t a = *(const uint32_t *)pa;
  uint32_t b = *(const uint32_t *)pb;
  return a < b ? -1 : a > b ? 1 : 0;
}

static int obs_edge_qcmp(const void *pa, const void *pb) {
  const obs_edge_t *a = (const obs_edge_t *)pa;
  const obs_edge_t *b = (const obs_edge_t *)pb;
  if (a->u != b->u) return a->u < b->u ? -1 : 1;
  if (a->act_id != b->act_id) return a->act_id < b->act_id ? -1 : 1;
  if (a->v != b->v) return a->v < b->v ? -1 : 1;
  return 0;
}

static void obs_push_edge(act_tstat_t *ts, uint32_t u, uint32_t v, int act_id) {
  if (ts->obs_en == ts->obs_ecap) {
    size_t nc = ts->obs_ecap ? ts->obs_ecap * 2 : 1024;
    ts->obs_edges = realloc(ts->obs_edges, nc * sizeof(obs_edge_t));
    if (!ts->obs_edges) { perror("realloc"); exit(75); }
    ts->obs_ecap = nc;
  }
  ts->obs_edges[ts->obs_en++] = (obs_edge_t){u, v, act_id};
}

static void act_stats_init(int nt) {
  int na = tl_spec.nactops;
  act_tstat = aligned_alloc(64, (size_t)nt * sizeof(act_tstat_t));
  if (!act_tstat) { perror("aligned_alloc"); exit(75); }
  memset(act_tstat, 0, (size_t)nt * sizeof(act_tstat_t));
  size_t n = na > 0 ? (size_t)na : 1;
  for (int i = 0; i < nt; i++) {
    act_tstat[i].hits = calloc(n, sizeof(uint64_t));
    act_tstat[i].edges = calloc(n, sizeof(uint64_t));
    act_tstat[i].pairs = calloc(n, sizeof(uint64_t));
    act_tstat[i].nondet = calloc(n, sizeof(uint64_t));
    act_tstat[i].max_branch = calloc(n, sizeof(uint64_t));
    if (!act_tstat[i].hits || !act_tstat[i].edges || !act_tstat[i].pairs ||
        !act_tstat[i].nondet || !act_tstat[i].max_branch) {
      perror("calloc"); exit(75);
    }
  }
  const char *oe = getenv("TLAC_OBS_VARS");
  if (oe && *oe && NV > 0) {
    obs_idx = malloc((size_t)NV * sizeof(int));
    if (!obs_idx) { perror("malloc"); exit(75); }
    obs_n = 0;
    for (int i = 0; i < NV; i++) {
      if (obs_name_in_csv(oe, tl_spec.varnames[i])) obs_idx[obs_n++] = i;
    }
    if (obs_n > 0 && obs_n < NV) {
      obs_mode = 1;
      obs_shards = aligned_alloc(64, OBS_NSHARD * sizeof(obs_shard_t));
      if (!obs_shards) { perror("aligned_alloc"); exit(75); }
      memset(obs_shards, 0, OBS_NSHARD * sizeof(obs_shard_t));
    } else {
      free(obs_idx);
      obs_idx = NULL;
      obs_n = 0;
      obs_mode = 0;
    }
  }
}

static inline void act_stats_begin(void) {
  tl_act_id = -1;
  st_en = 0;
}

static inline int st_edge_cmp_core(const st_edge_t *a, const st_edge_t *b, const uint32_t *wb, uint32_t nw) {
  if (a->act_id != b->act_id) return a->act_id < b->act_id ? -1 : 1;
  if (a->h != b->h) return a->h < b->h ? -1 : 1;
  if (nw) return memcmp(wb + a->w_off, wb + b->w_off, (size_t)nw * sizeof(uint32_t));
  return 0;
}

static int st_edge_qcmp(const void *pa, const void *pb) {
  return st_edge_cmp_core((const st_edge_t *)pa, (const st_edge_t *)pb, st_sort_w, st_sort_nw);
}

static void act_stats_record(int act_id, const uint32_t *w, uint64_t h) {
  uint32_t nw = (uint32_t)(NW ? NW : 1);
  if (st_en == st_ecap) {
    size_t nc = st_ecap ? st_ecap * 2 : 64;
    st_ebuf = realloc(st_ebuf, nc * sizeof(st_edge_t));
    st_wbuf = realloc(st_wbuf, nc * (size_t)nw * sizeof(uint32_t));
    if (!st_ebuf || !st_wbuf) { perror("realloc"); exit(75); }
    st_ecap = nc;
  }
  uint32_t woff = (uint32_t)(st_en * (size_t)nw);
  if (NW) memcpy(st_wbuf + woff, w, (size_t)NW * sizeof(uint32_t));
  else st_wbuf[woff] = 0;
  st_ebuf[st_en].act_id = act_id;
  st_ebuf[st_en].h = h;
  st_ebuf[st_en].w_off = woff;
  st_en++;
}

static void act_stats_end(int t, const V *cur) {
  act_tstat_t *ts = &act_tstat[t];
  ts->expanded++;
  size_t n = st_en;
  st_en = 0;
  if (n == 0) return;
  uint32_t nw = (uint32_t)NW;
  if (n <= 32) {
    for (size_t i = 1; i < n; i++) {
      st_edge_t cur_e = st_ebuf[i];
      size_t j = i;
      while (j > 0 && st_edge_cmp_core(&st_ebuf[j - 1], &cur_e, st_wbuf, nw) > 0) {
        st_ebuf[j] = st_ebuf[j - 1];
        j--;
      }
      st_ebuf[j] = cur_e;
    }
  } else {
    st_sort_w = st_wbuf;
    st_sort_nw = nw;
    qsort(st_ebuf, n, sizeof(st_edge_t), st_edge_qcmp);
  }
  int na = tl_spec.nactops;
  uint32_t obs_u = obs_mode ? obs_intern_slots(cur) : 0;
  uint64_t state_edges = 0;
  size_t i = 0;
  while (i < n) {
    int a = st_ebuf[i].act_id;
    size_t j = i + 1;
    uint64_t dist = 1;
    size_t ovn = 0;
    if (obs_mode && a >= 0 && a < na) {
      if (st_ovcap < 1) {
        st_ovcap = 64;
        st_ovbuf = realloc(st_ovbuf, st_ovcap * sizeof(uint32_t));
        if (!st_ovbuf) { perror("realloc"); exit(75); }
      }
      V us[NS];
      unpack(st_wbuf + st_ebuf[i].w_off, us);
      st_ovbuf[ovn++] = obs_intern_slots(us);
    }
    while (j < n && st_ebuf[j].act_id == a) {
      if (st_ebuf[j].h != st_ebuf[j - 1].h ||
          (nw && memcmp(st_wbuf + st_ebuf[j].w_off, st_wbuf + st_ebuf[j - 1].w_off, (size_t)nw * sizeof(uint32_t)) != 0)) {
        dist++;
        if (obs_mode && a >= 0 && a < na) {
          if (ovn == st_ovcap) {
            st_ovcap = st_ovcap ? st_ovcap * 2 : 64;
            st_ovbuf = realloc(st_ovbuf, st_ovcap * sizeof(uint32_t));
            if (!st_ovbuf) { perror("realloc"); exit(75); }
          }
          V us[NS];
          unpack(st_wbuf + st_ebuf[j].w_off, us);
          st_ovbuf[ovn++] = obs_intern_slots(us);
        }
      }
      j++;
    }
    uint64_t raw = (uint64_t)(j - i);
    if (a >= 0 && a < na) {
      ts->hits[a] += raw;
      ts->edges[a] += dist;
      ts->pairs[a] += 1;
      if (dist > 1) ts->nondet[a] += 1;
      if (dist > ts->max_branch[a]) ts->max_branch[a] = dist;
      if (obs_mode && ovn > 0) {
        if (ovn <= 32) {
          for (size_t p = 1; p < ovn; p++) {
            uint32_t cv = st_ovbuf[p];
            size_t q = p;
            while (q > 0 && st_ovbuf[q - 1] > cv) {
              st_ovbuf[q] = st_ovbuf[q - 1];
              q--;
            }
            st_ovbuf[q] = cv;
          }
        } else {
          qsort(st_ovbuf, ovn, sizeof(uint32_t), obs_u32_qcmp);
        }
        obs_push_edge(ts, obs_u, st_ovbuf[0], a);
        for (size_t p = 1; p < ovn; p++) {
          if (st_ovbuf[p] != st_ovbuf[p - 1]) obs_push_edge(ts, obs_u, st_ovbuf[p], a);
        }
      }
    }
    state_edges += dist;
    i = j;
  }
  ts->total_edges += state_edges;
  if (state_edges > ts->max_out_degree) ts->max_out_degree = state_edges;
}

static void act_stats_report(void) {
  if (!act_tstat) return;
  int na = tl_spec.nactops;
  if (na <= 0) return;
  uint64_t *hits = calloc((size_t)na, sizeof(uint64_t));
  uint64_t *edges = calloc((size_t)na, sizeof(uint64_t));
  uint64_t *pairs = calloc((size_t)na, sizeof(uint64_t));
  uint64_t *nondet = calloc((size_t)na, sizeof(uint64_t));
  uint64_t *maxb = calloc((size_t)na, sizeof(uint64_t));
  if (!hits || !edges || !pairs || !nondet || !maxb) { perror("calloc"); exit(75); }
  uint64_t expanded = 0, tot_out = 0, max_out = 0;
  for (int t = 0; t < NT; t++) {
    expanded += act_tstat[t].expanded;
    tot_out += act_tstat[t].total_edges;
    if (act_tstat[t].max_out_degree > max_out) max_out = act_tstat[t].max_out_degree;
    for (int a = 0; a < na; a++) {
      hits[a] += act_tstat[t].hits[a];
      edges[a] += act_tstat[t].edges[a];
      pairs[a] += act_tstat[t].pairs[a];
      nondet[a] += act_tstat[t].nondet[a];
      if (act_tstat[t].max_branch[a] > maxb[a]) maxb[a] = act_tstat[t].max_branch[a];
    }
  }
  uint64_t tot_edges = 0, tot_pairs = 0, tot_nondet = 0, gmaxb = 0;
  int ndead = 0;
  for (int a = 0; a < na; a++) {
    tot_edges += edges[a];
    tot_pairs += pairs[a];
    tot_nondet += nondet[a];
    if (maxb[a] > gmaxb) gmaxb = maxb[a];
    if (hits[a] == 0) ndead++;
  }
  uint64_t tot_det = tot_pairs - tot_nondet;
  double det_pct = tot_pairs ? 100.0 * (double)tot_det / (double)tot_pairs : 100.0;
  printf("Action coverage & permissiveness (%d actions, %llu states expanded, %llu edges, %llu pairs, %llu det_pairs, %.1f%% det, max_branch=%llu, max_out=%llu):\n",
         na, (unsigned long long)expanded, (unsigned long long)tot_edges,
         (unsigned long long)tot_pairs, (unsigned long long)tot_det, det_pct,
         (unsigned long long)gmaxb, (unsigned long long)max_out);
  for (int a = 0; a < na; a++) {
    const char *nm = (tl_spec.actopnames && tl_spec.actopnames[a]) ? tl_spec.actopnames[a] : "?";
    uint64_t dp = pairs[a] - nondet[a];
    double pct = pairs[a] ? 100.0 * (double)dp / (double)pairs[a] : 100.0;
    printf("  action %s: hits=%llu edges=%llu pairs=%llu nondet=%llu max_branch=%llu det=%.1f%%\n",
           nm, (unsigned long long)hits[a], (unsigned long long)edges[a],
           (unsigned long long)pairs[a], (unsigned long long)nondet[a],
           (unsigned long long)maxb[a], pct);
  }
  if (ndead == 0) {
    printf("Dead actions (0): none\n");
  } else {
    printf("Dead actions (%d):", ndead);
    for (int a = 0; a < na; a++) {
      if (hits[a] == 0) printf(" %s", (tl_spec.actopnames && tl_spec.actopnames[a]) ? tl_spec.actopnames[a] : "?");
    }
    printf("\n");
    if (bfsdone) {
      for (int a = 0; a < na; a++) {
        if (hits[a] == 0) {
          printf("Warning: dead action %s (0 hits)\n",
                 (tl_spec.actopnames && tl_spec.actopnames[a]) ? tl_spec.actopnames[a] : "?");
        }
      }
    }
  }
  if (obs_mode && bfsdone) {
    size_t tot_raw = 0;
    for (int t = 0; t < NT; t++) tot_raw += act_tstat[t].obs_en;
    uint64_t n_obs_states = 0;
    for (uint32_t si = 0; si < OBS_NSHARD; si++) n_obs_states += obs_shards[si].cnt;
    uint64_t *o_edges = calloc((size_t)na, sizeof(uint64_t));
    uint64_t *o_pairs = calloc((size_t)na, sizeof(uint64_t));
    uint64_t *o_nondet = calloc((size_t)na, sizeof(uint64_t));
    uint64_t *o_maxb = calloc((size_t)na, sizeof(uint64_t));
    if (!o_edges || !o_pairs || !o_nondet || !o_maxb) { perror("calloc"); exit(75); }
    if (tot_raw > 0) {
      obs_edge_t *all = malloc(tot_raw * sizeof(obs_edge_t));
      if (!all) { perror("malloc"); exit(75); }
      size_t pos = 0;
      for (int t = 0; t < NT; t++) {
        if (act_tstat[t].obs_en) {
          memcpy(all + pos, act_tstat[t].obs_edges, act_tstat[t].obs_en * sizeof(obs_edge_t));
          pos += act_tstat[t].obs_en;
        }
        free(act_tstat[t].obs_edges);
        act_tstat[t].obs_edges = NULL;
        act_tstat[t].obs_en = 0;
        act_tstat[t].obs_ecap = 0;
      }
      qsort(all, tot_raw, sizeof(obs_edge_t), obs_edge_qcmp);
      size_t idx = 0;
      while (idx < tot_raw) {
        uint32_t u = all[idx].u;
        int a = all[idx].act_id;
        size_t j = idx + 1;
        uint64_t dist = 1;
        while (j < tot_raw && all[j].u == u && all[j].act_id == a) {
          if (all[j].v != all[j - 1].v) dist++;
          j++;
        }
        if (a >= 0 && a < na) {
          o_edges[a] += dist;
          o_pairs[a] += 1;
          if (dist > 1) o_nondet[a] += 1;
          if (dist > o_maxb[a]) o_maxb[a] = dist;
        }
        idx = j;
      }
      free(all);
    }
    uint64_t ot_edges = 0, ot_pairs = 0, ot_nondet = 0, ogmaxb = 0;
    for (int a = 0; a < na; a++) {
      ot_edges += o_edges[a];
      ot_pairs += o_pairs[a];
      ot_nondet += o_nondet[a];
      if (o_maxb[a] > ogmaxb) ogmaxb = o_maxb[a];
    }
    uint64_t ot_det = ot_pairs - ot_nondet;
    double odet_pct = ot_pairs ? 100.0 * (double)ot_det / (double)ot_pairs : 100.0;
    printf("Projected obs permissiveness (%d/%d vars, %llu obs states, %llu edges, %llu pairs, %llu det_pairs, %.1f%% det, max_branch=%llu):\n",
           obs_n, NV, (unsigned long long)n_obs_states, (unsigned long long)ot_edges,
           (unsigned long long)ot_pairs, (unsigned long long)ot_det, odet_pct,
           (unsigned long long)ogmaxb);
    for (int a = 0; a < na; a++) {
      const char *nm = (tl_spec.actopnames && tl_spec.actopnames[a]) ? tl_spec.actopnames[a] : "?";
      uint64_t dp = o_pairs[a] - o_nondet[a];
      double pct = o_pairs[a] ? 100.0 * (double)dp / (double)o_pairs[a] : 100.0;
      printf("  obs_action %s: edges=%llu pairs=%llu nondet=%llu max_branch=%llu det=%.1f%%\n",
             nm, (unsigned long long)o_edges[a], (unsigned long long)o_pairs[a],
             (unsigned long long)o_nondet[a], (unsigned long long)o_maxb[a], pct);
    }
    free(o_edges); free(o_pairs); free(o_nondet); free(o_maxb);
    for (uint32_t si = 0; si < OBS_NSHARD; si++) {
      free(obs_shards[si].fp);
      free(obs_shards[si].slot);
      free(obs_shards[si].keys);
    }
    free(obs_shards);
    obs_shards = NULL;
    free(obs_idx);
    obs_idx = NULL;
  }
  free(hits); free(edges); free(pairs); free(nondet); free(maxb);
  (void)tot_out;
}
#endif

#ifdef TLAC_DUMP_DOT
static FILE *dot_fp;
static long dot_hdr;
static int dot_actlabels;
static int dot_err;
static pthread_mutex_t dot_mtx = PTHREAD_MUTEX_INITIALIZER;
static __thread FILE *dot_mem;
static __thread char *dot_mbuf;
static __thread size_t dot_mlen;

static void dot_unpack_wrap(const uint32_t *w, V *s);

static void dot_open(void) {
  const char *path = getenv("TLAC_DUMP_DOT");
  if (!path || !*path) return;
  const char *al = getenv("TLAC_DUMP_ACTIONLABELS");
  dot_actlabels = (al && *al && strcmp(al, "0") != 0) ? 1 : 0;
  dot_fp = fopen(path, "wb");
  if (!dot_fp) { perror("fopen"); exit(75); }
  setvbuf(dot_fp, NULL, _IOFBF, 1 << 18);
  fputs("strict digraph DiskGraph {\nnodesep=0.35;\nsubgraph cluster_graph {\ncolor=\"white\";\n", dot_fp);
  dot_hdr = ftell(dot_fp);
}

static void dot_thread_flush(int reopen);

static void dot_stop(int searched) {
  if (!dot_fp) return;
  if (searched) {
    dot_thread_flush(0);
    fputs("}\n}\n", dot_fp);
  }
  fflush(dot_fp);
  if (!searched && ftruncate(fileno(dot_fp), dot_hdr) != 0) dot_err = 1;
  fclose(dot_fp);
  dot_fp = NULL;
}

static void dot_thread_open(void) {
  if (!dot_fp) return;
  dot_mem = open_memstream(&dot_mbuf, &dot_mlen);
  if (!dot_mem) { perror("open_memstream"); exit(75); }
}

static void dot_thread_flush(int reopen) {
  if (!dot_mem) return;
  if (fclose(dot_mem) != 0) dot_err = 1;
  dot_mem = NULL;
  if (dot_mlen) {
    pthread_mutex_lock(&dot_mtx);
    if (fwrite(dot_mbuf, 1, dot_mlen, dot_fp) != dot_mlen) dot_err = 1;
    pthread_mutex_unlock(&dot_mtx);
  }
  free(dot_mbuf);
  dot_mbuf = NULL;
  dot_mlen = 0;
  if (reopen) {
    dot_mem = open_memstream(&dot_mbuf, &dot_mlen);
    if (!dot_mem) { perror("open_memstream"); exit(75); }
  }
}

static void dot_write_state_label(FILE *f, const uint32_t *w) {
  V u[NS ? NS : 1];
  V b[NV ? NV : 1];
  dot_unpack_wrap(w, u);
  const V *vals = u;
  if (tl_spec.boxall) {
    tl_spec.boxall(u, b);
    vals = b;
  }
  for (int i = 0; i < NV; i++) {
    if (i) fputs("\\n", f);
    if (NV == 1) fprintf(f, "%s = ", tl_spec.varnames[i]);
    else fprintf(f, "/\\\\ %s = ", tl_spec.varnames[i]);
    tl_print_dot(f, vals[i]);
  }
}

static void dot_emit_init(uint64_t idx, const uint32_t *w) {
  if (!dot_fp) return;
  uint64_t m = TL_MARK();
  fprintf(dot_fp, "%llu [label=\"", (unsigned long long)idx);
  dot_write_state_label(dot_fp, w);
  fputs("\",style = filled]\n", dot_fp);
  TL_REL0(m);
}

static void dot_emit_edge(uint64_t src, uint64_t dst, int isnew, const uint32_t *w, int aid) {
  if (!dot_fp) return;
  const char *an = "";
  if (dot_actlabels && aid >= 0 && aid < tl_spec.nactops && tl_spec.actopnames && tl_spec.actopnames[aid]) an = tl_spec.actopnames[aid];
  fprintf(dot_mem, "%llu -> %llu [label=\"%s\",color=\"black\",fontcolor=\"black\"];\n", (unsigned long long)src, (unsigned long long)dst, an);
  if (isnew) {
    uint64_t m = TL_MARK();
    fprintf(dot_mem, "%llu [label=\"", (unsigned long long)dst);
    dot_write_state_label(dot_mem, w);
    fputs("\"];\n", dot_mem);
    TL_REL0(m);
  }
  if (ftell(dot_mem) >= 131072) dot_thread_flush(1);
}

static void dot_close(int ok) {
  if (!dot_fp) return;
  if (ok) fputs("}\n}\n", dot_fp);
  if (ferror(dot_fp)) dot_err = 1;
  if (fclose(dot_fp) != 0) dot_err = 1;
  dot_fp = NULL;
  if (ok && dot_err) {
    fprintf(stderr, "Error: failed writing TLAC_DUMP_DOT output\n");
    _exit(75);
  }
}
#endif

#if defined(__x86_64__) || defined(__i386__)
#define CPU_RELAX() __builtin_ia32_pause()
#elif defined(__aarch64__)
#define CPU_RELAX() __asm__ __volatile__("yield")
#else
#define CPU_RELAX() ((void)0)
#endif

static inline void lock(atomic_int *l) {
  for (;;) {
    if (!atomic_exchange_explicit(l, 1, memory_order_acquire)) return;
    while (atomic_load_explicit(l, memory_order_relaxed)) CPU_RELAX();
  }
}
static inline void unlock(atomic_int *l) { atomic_store_explicit(l, 0, memory_order_release); }

static void *reserve(size_t bytes) {
  void *p = mmap(NULL, bytes, PROT_READ | PROT_WRITE, MAP_PRIVATE | MAP_ANONYMOUS | MAP_NORESERVE, -1, 0);
  if (p == MAP_FAILED) { perror("mmap"); exit(75); }
#ifdef MADV_HUGEPAGE
  madvise(p, bytes, MADV_HUGEPAGE);
#endif
  return p;
}


static void elog_need(elog_t *l, uint64_t k) {
  if (l->n + k <= l->cap) return;
  uint64_t nc = l->cap ? l->cap * 2 : 1u << 16;
  while (nc < l->n + k) nc *= 2;
  uint32_t *np = realloc(l->p, nc * 4);
  if (!np) { perror("realloc"); exit(75); }
  l->p = np;
  l->cap = nc;
}

static inline int sbit(uint64_t v, int b) { return (int)((sbits[v * (uint64_t)SW + (uint64_t)(b >> 6)] >> (b & 63)) & 1u); }
static inline const uint32_t *adj(uint64_t v) { uint64_t x = eix[v]; return elogs[x >> 48].p + (x & 0xFFFFFFFFFFFFull); }

static inline uint64_t mix64(uint64_t k) {
  k ^= k >> 30;
  k *= 0xbf58476d1ce4e5b9ull;
  k ^= k >> 27;
  k *= 0x94d049bb133111ebull;
  return k ^ (k >> 31);
}

static inline uint64_t shash128(uint64_t a, uint64_t b) {
  uint64_t h = (a ^ 0x84222325cbf29ce4ull) * 0x9e3779b97f4a7c15ull;
  h = (h ^ b) * 0xff51afd7ed558ccdull;
  h ^= h >> 33;
  h *= 0xc4ceb9fe1a85ec53ull;
  return h ^ (h >> 33);
}

static inline uint64_t shash_nw(const uint32_t *s, int nw) {
  if (nw == 2) return mix64((uint64_t)s[0] | ((uint64_t)s[1] << 32));
  if (nw == 1) return mix64((uint64_t)s[0]);
  if (nw == 4) return shash128((uint64_t)s[0] | ((uint64_t)s[1] << 32), (uint64_t)s[2] | ((uint64_t)s[3] << 32));
  if (nw == 3) return shash128((uint64_t)s[0] | ((uint64_t)s[1] << 32), (uint64_t)s[2]);
  uint64_t h = 0x84222325cbf29ce4ull;
  int i = 0;
  for (; i + 1 < nw; i += 2) {
    uint64_t w = (uint64_t)s[i] | ((uint64_t)s[i + 1] << 32);
    h = (h ^ w) * 0x9e3779b97f4a7c15ull;
    h ^= h >> 31;
  }
  if (i < nw) {
    h = (h ^ s[i]) * 0x9e3779b97f4a7c15ull;
    h ^= h >> 31;
  }
  h ^= h >> 33;
  h *= 0xff51afd7ed558ccdull;
  h ^= h >> 33;
  h *= 0xc4ceb9fe1a85ec53ull;
  return h ^ (h >> 33);
}

static inline uint64_t shash(const uint32_t *s) { return shash_nw(s, NW); }


static inline uint64_t vtab_bytes(uint64_t cap) { return sizeof(vtab_t) + cap * (sizeof(uint32_t) + 1); }

static inline int st_eq_nw(const uint32_t *a, const uint32_t *b, int nw) {
  if (nw == 1) return a[0] == b[0];
  if (nw == 2) {
    uint64_t x, y;
    memcpy(&x, a, 8);
    memcpy(&y, b, 8);
    return x == y;
  }
  if (nw == 3) {
    uint64_t x, y;
    memcpy(&x, a, 8);
    memcpy(&y, b, 8);
    return x == y && a[2] == b[2];
  }
  if (nw == 4) {
    uint64_t x0, y0, x1, y1;
    memcpy(&x0, a, 8);
    memcpy(&y0, b, 8);
    memcpy(&x1, a + 2, 8);
    memcpy(&y1, b + 2, 8);
    return ((x0 ^ y0) | (x1 ^ y1)) == 0;
  }
  return memcmp(a, b, (size_t)nw * 4) == 0;
}

static void shard_grow(uint32_t si) {
  vtab_t *o = atomic_load_explicit(&vtabs[si], memory_order_relaxed);
  uint64_t ocap = o ? o->cap : 0;
  uint64_t ncap = ocap ? ocap * 2 : 128;
  vtab_t *n = calloc(1, vtab_bytes(ncap));
  if (!n) { perror("calloc"); exit(75); }
  n->cap = ncap;
  n->fp = (_Atomic uint8_t *)(n->tab + ncap);
  for (uint64_t i = 0; i < ocap; i++) {
    if (i + 8 < ocap && atomic_load_explicit(&o->fp[i + 8], memory_order_relaxed)) {
      uint32_t pe = atomic_load_explicit(&o->tab[i + 8], memory_order_relaxed);
      __builtin_prefetch(states + (uint64_t)(pe - 1) * NW);
    }
    uint8_t f = atomic_load_explicit(&o->fp[i], memory_order_relaxed);
    if (!f) continue;
    uint32_t e = atomic_load_explicit(&o->tab[i], memory_order_relaxed);
    uint64_t h = __builtin_expect(views != NULL, 0) ? mix64((uint64_t)views[e - 1]) : shash(states + (uint64_t)(e - 1) * NW), j = h & (ncap - 1);
    while (atomic_load_explicit(&n->fp[j], memory_order_relaxed)) j = (j + 1) & (ncap - 1);
    atomic_store_explicit(&n->tab[j], e, memory_order_relaxed);
    atomic_store_explicit(&n->fp[j], f, memory_order_relaxed);
  }
  atomic_store_explicit(&vtabs[si], n, memory_order_release);
  if (o) tl_retire(o, vtab_bytes(ocap));
}

static inline __attribute__((always_inline)) int64_t vprobe_nw(vtab_t *tb, const uint32_t *s, uint64_t h, uint64_t *slot, int nw) {
  uint64_t mask = tb->cap - 1, j = h & mask;
  uint8_t f = (uint8_t)(0x80u | (h >> 57));
  for (;;) {
    uint8_t x = atomic_load_explicit(&tb->fp[j], memory_order_acquire);
    if (!x) { *slot = j; return -1; }
    if (x == f) {
      uint32_t e = atomic_load_explicit(&tb->tab[j], memory_order_relaxed);
      if (st_eq_nw(states + (uint64_t)(e - 1) * (uint64_t)nw, s, nw)) return (int64_t)e - 1;
    }
    j = (j + 1) & mask;
  }
}

static inline int64_t vprobe(vtab_t *tb, const uint32_t *s, uint64_t h, uint64_t *slot) {
  return vprobe_nw(tb, s, h, slot, NW);
}

static void alloc_chunk(void) {
  ch_cur = atomic_fetch_add_explicit(&nalloc, CHUNK_IX, memory_order_relaxed);
  ch_end = ch_cur + CHUNK_IX;
  if (ch_end >= HOLE) tl_fail(75 | TL_LOCAL, "state table full");
  if (NW) {
    size_t step = 4096u / ((size_t)NW * 4u);
    if (!step) step = 1;
    for (uint64_t i = ch_cur; i < ch_end; i += step) states[i * (uint64_t)NW] = 0;
  }
  for (uint64_t i = ch_cur; i < ch_end; i += 1024u) parent[i] = 0;
  if (__builtin_expect(views != NULL, 0)) for (uint64_t i = ch_cur; i < ch_end; i += 1024u) views[i] = 0;
}

static inline __attribute__((always_inline)) int64_t insert_locked_nw(const uint32_t *s, uint64_t h, uint32_t par, vtab_t *old_tb, uint64_t old_slot, int *isnew, int nw) {
  uint8_t f = (uint8_t)(0x80u | (h >> 57));
  uint32_t si = (uint32_t)((h >> 40) & (NSHARD - 1));
  shard_t *sh = &shards[si];
  vtab_t *tb = atomic_load_explicit(&vtabs[si], memory_order_relaxed);
  if (!tb || (sh->cnt + 1) * 5 > tb->cap * 4) { shard_grow(si); tb = atomic_load_explicit(&vtabs[si], memory_order_relaxed); }
  uint64_t j;
  if (tb == old_tb && atomic_load_explicit(&tb->fp[old_slot], memory_order_relaxed) == 0) {
    j = old_slot;
  } else {
    int64_t r = vprobe_nw(tb, s, h, &j, nw);
    if (r >= 0) { *isnew = 0; return r; }
  }
  if (__builtin_expect(ch_cur == ch_end, 0)) alloc_chunk();
  uint64_t idx = ch_cur++;
  tstat[tid].nnew++;
  if (nw == 2) { memcpy(states + idx * 2, s, 8); }
  else if (nw == 4) memcpy(states + idx * 4, s, 16);
  else if (nw == 3) { memcpy(states + idx * 3, s, 8); states[idx * 3 + 2] = s[2]; }
  else if (nw == 1) states[idx] = s[0];
  else if (nw) memcpy(states + idx * (uint64_t)nw, s, (size_t)nw * 4);
  parent[idx] = par;
  atomic_store_explicit(&tb->tab[j], (uint32_t)(idx + 1), memory_order_relaxed);
  atomic_store_explicit(&tb->fp[j], f, memory_order_release);
  sh->cnt++;
  *isnew = 1;
  return (int64_t)idx;
}

static int64_t insert_locked(const uint32_t *s, uint64_t h, uint32_t par, vtab_t *old_tb, uint64_t old_slot, int *isnew) {
  return insert_locked_nw(s, h, par, old_tb, old_slot, isnew, NW);
}

static int64_t insert(const uint32_t *s, uint32_t par, int *isnew) {
  uint64_t h = shash(s);
  uint32_t k = (uint32_t)((h >> 40) & (NSHARD - 1));
  vtab_t *tb = atomic_load_explicit(&vtabs[k], memory_order_acquire);
  uint64_t slot = 0;
  if (tb) {
    int64_t r = vprobe(tb, s, h, &slot);
    if (r >= 0) { *isnew = 0; return r; }
  }
  lock(&shards[k].lk);
  int64_t r = insert_locked(s, h, par, tb, slot, isnew);
  unlock(&shards[k].lk);
  return r;
}

static int64_t vprobe_view(vtab_t *tb, V vw, uint64_t h, uint64_t *slot) {
  uint64_t mask = tb->cap - 1, j = h & mask;
  uint8_t f = (uint8_t)(0x80u | (h >> 57));
  for (;;) {
    uint8_t x = atomic_load_explicit(&tb->fp[j], memory_order_acquire);
    if (!x) { *slot = j; return -1; }
    if (x == f) {
      uint32_t e = atomic_load_explicit(&tb->tab[j], memory_order_relaxed);
      if (views[e - 1] == vw) return (int64_t)e - 1;
    }
    j = (j + 1) & mask;
  }
}

static int64_t insert_view(const uint32_t *s, V vw, uint32_t par, int *isnew) {
  uint64_t h = mix64((uint64_t)vw);
  uint8_t f = (uint8_t)(0x80u | (h >> 57));
  uint32_t si = (uint32_t)((h >> 40) & (NSHARD - 1));
  vtab_t *old_tb = atomic_load_explicit(&vtabs[si], memory_order_acquire);
  uint64_t old_slot = 0;
  if (old_tb) {
    int64_t r = vprobe_view(old_tb, vw, h, &old_slot);
    if (r >= 0) { *isnew = 0; return r; }
  }
  shard_t *sh = &shards[si];
  lock(&sh->lk);
  vtab_t *tb = atomic_load_explicit(&vtabs[si], memory_order_relaxed);
  if (!tb || (sh->cnt + 1) * 5 > tb->cap * 4) { shard_grow(si); tb = atomic_load_explicit(&vtabs[si], memory_order_relaxed); }
  uint64_t j;
  if (tb == old_tb && atomic_load_explicit(&tb->fp[old_slot], memory_order_relaxed) == 0) {
    j = old_slot;
  } else {
    int64_t r = vprobe_view(tb, vw, h, &j);
    if (r >= 0) { unlock(&sh->lk); *isnew = 0; return r; }
  }
  if (__builtin_expect(ch_cur == ch_end, 0)) alloc_chunk();
  uint64_t idx = ch_cur++;
  tstat[tid].nnew++;
  if (NW) memcpy(states + idx * (uint64_t)NW, s, (size_t)NW * 4);
  parent[idx] = par;
  views[idx] = vw;
  atomic_store_explicit(&tb->tab[j], (uint32_t)(idx + 1), memory_order_relaxed);
  atomic_store_explicit(&tb->fp[j], f, memory_order_release);
  sh->cnt++;
  unlock(&sh->lk);
  *isnew = 1;
  return (int64_t)idx;
}


static double elapsed(void) {
  struct timespec t;
  clock_gettime(CLOCK_MONOTONIC, &t);
  return (double)(t.tv_sec - t0.tv_sec) + (double)(t.tv_nsec - t0.tv_nsec) / 1e9;
}

static uint64_t distinct(void) {
  if (DISK) return dshow;
  uint64_t n = 0;
  for (int i = 0; i < NT; i++) n += tstat[i].nnew;
  return n;
}

static uint64_t total_gen(void) {
  uint64_t g = 0;
  for (int i = 0; i < NT; i++) g += tstat[i].gen;
  return g;
}

static uint64_t queued(void) {
  if (DISK) return dqueue;
  uint64_t n = atomic_load(&nalloc), x = atomic_load(&next_ix);
  uint64_t lo = x < lvl_hi ? x : lvl_hi;
  return n > lo ? n - lo : 0;
}

#define PHC(p, st, e) ({ int _sp = tl_phase; const V *_ss = tl_phstate; tl_phase = (p); tl_phstate = (st); int _r = (e); tl_phase = _sp; tl_phstate = _ss; _r; })

static void print_vars_act(int k, const V *b, int init, const char *act) {
  if (k) {
    if (act) printf("State %d: <%s>\n", k, act);
    else printf("State %d:%s\n", k, init ? " <Initial predicate>" : "");
  }
  for (int i = 0; i < NV; i++) {
    printf(NV == 1 ? "%s = " : "/\\ %s = ", tl_spec.varnames[i]);
    tl_print(stdout, b[i]);
    printf("\n");
  }
  printf("\n");
}

static void print_vars(int k, const V *b, int init) {
  print_vars_act(k, b, init, NULL);
}

static void print_state(int k, const V *s, int init) {
  if (!tl_spec.boxall) { print_vars(k, s, init); return; }
  V b[NV];
  tl_spec.boxall(s, b);
  print_vars(k, b, init);
}

static void unpack(const uint32_t *w, V *s) {
  if (tl_spec.unpack) tl_spec.unpack(w, s);
  else memcpy(s, w, (size_t)NW * 4);
}
#ifdef TLAC_DUMP_DOT
static void dot_unpack_wrap(const uint32_t *w, V *s) { unpack(w, s); }
#endif

static int pack(const V *s, uint32_t *w) {
#if defined(TLAC_LAZY_FCN) && defined(TLAC_ASSERT_LAZY)
  for (int i = 0; i < NS; i++) {
    if (s[i] != VNONE && s[i] != VOOT && (!tl_spec.typed || !tl_spec.typed[i])) {
      if ((s[i] & VT) || VHASLAZY(s[i]) || tl_v_has_lazy_walk(s[i])) { fprintf(stderr, "TLAC_ASSERT_LAZY: pack lazy slot %d\n", i); abort(); }
    }
  }
#endif
  if (tl_spec.pack) {
    int ok = tl_spec.pack(s, w);
#ifdef TLAC_ORACLE
    if (ok && __builtin_expect(ofp != NULL, 0)) oracle_check_pack(s, w);
#endif
    return ok;
  }
  memcpy(w, s, (size_t)NW * 4);
#ifdef TLAC_ORACLE
  if (__builtin_expect(ofp != NULL, 0)) oracle_check_pack(s, w);
#endif
  return 1;
}

#ifdef TLAC_ORACLE
static __attribute__((noinline)) void oracle_check_pack(const V *s, const uint32_t *w) {
  if (!NV) return;
  int svt = tl_transient;
  tl_transient = 1;
  uint64_t m = TL_MARK();
  V u[NS ? NS : 1];
  unpack(w, u);
  if (tl_spec.boxall) {
    V b0[NV], b1[NV];
    tl_spec.boxall(s, b0);
    tl_spec.boxall(u, b1);
    for (int i = 0; i < NV; i++) {
      if (!veq(b0[i], b1[i])) {
        tl_err_lock();
        printf("Error: oracle mismatch: pack/unpack round trip failed on variable %s\n", tl_spec.varnames[i]);
        fflush(stdout);
        oracle_abort();
        _exit(7);
      }
    }
  } else {
    for (int i = 0; i < NS; i++) {
      if (!veq(s[i], u[i])) {
        tl_err_lock();
        printf("Error: oracle mismatch: pack/unpack round trip failed on slot %d\n", i);
        fflush(stdout);
        oracle_abort();
        _exit(7);
      }
    }
  }
  TL_REL0(m);
  tl_transient = svt;
}

static __attribute__((noinline)) void oracle_check_canon_pack(const V *ps, const uint32_t *w) {
  if (!NV) return;
  uint32_t w0[NW ? NW : 1], w2[NW ? NW : 1];
  w0[0] = 0; w2[0] = 0;
  if (tl_spec.pack) {
    if (tl_spec.pack(ps, w0)) oracle_check_pack(ps, w0);
  }
  int svt = tl_transient;
  tl_transient = 1;
  uint64_t m = TL_MARK();
  V u[NS ? NS : 1];
  unpack(w, u);
  int ok2 = tl_spec.pack ? tl_spec.pack(u, w2) : (memcpy(w2, u, (size_t)NW * 4), 1);
  if (!ok2 || (NW && memcmp(w, w2, (size_t)NW * 4) != 0)) {
    tl_err_lock();
    printf("Error: oracle mismatch: canon_pack/unpack round trip failed\n");
    fflush(stdout);
    oracle_abort();
    _exit(7);
  }
  TL_REL0(m);
  tl_transient = svt;
}
#endif

static void print_packed(int k, const uint32_t *w, int init) {
  V s[NS];
  unpack(w, s);
  print_state(k, s, init);
}


static void fvals(FILE *f, const V *b) {
  for (int i = 0; i < NV; i++) { fputc('\t', f); tl_oprint(f, b[i]); }
}

static void fslots(FILE *f, const V *s) {
  if (!tl_spec.boxall) { fvals(f, s); return; }
  V b[NV];
  tl_spec.boxall(s, b);
  fvals(f, b);
}

static void ovals(const V *b) { fvals(ofp, b); }

static void oslots(const V *s) { fslots(ofp, s); }

static void opacked(const uint32_t *w) {
  V s[NS];
  unpack(w, s);
  oslots(s);
}

static inline int rflt_hit(const uint32_t *w, uint64_t h);

static inline V *persist_slots(V *s1, V *psb, int sites) {
  if (ALL_TYPED) return s1;
  if (tl_spec.typed) {
    memcpy(psb, s1, (size_t)NS * sizeof(V));
    for (int k = 0; k < n_untyped; k++) {
      int i = untyped_ix[k];
      if (sites) TL_SITE(tl_spec.nsites + i);
      if (psb[i] != VOOT) psb[i] = tl_persist(psb[i]);
    }
  } else {
    for (int i = 0; i < NS; i++) {
      if (sites) TL_SITE(tl_spec.nsites + i);
      psb[i] = tl_persist(s1[i]);
    }
  }
  if (sites) TL_SITE(0);
  return psb;
}

static inline int pack_canon(const V *ps, uint32_t *w, int use_rflt) {
  if (tl_spec.canon_pack) {
    if (use_rflt) {
      if (!pack(ps, w)) return 0;
      if (rflt_hit(w, shash(w))) return -1;
    }
    int ok = tl_spec.canon_pack(ps, w) ? 1 : 0;
#ifdef TLAC_ORACLE
    if (ok && __builtin_expect(ofp != NULL, 0)) oracle_check_canon_pack(ps, w);
#endif
    return ok;
  }
  if (!tl_spec.nsym || tl_spec.pack) {
    if (!pack(ps, w)) return 0;
  }
  if (tl_spec.nsym) {
    if (use_rflt) {
      const uint32_t *rw = tl_spec.pack ? w : ps;
      if (rflt_hit(rw, shash(rw))) return -1;
    }
    V tmp[NS];
    int sv = tl_transient;
    tl_transient = 0;
    memcpy(tmp, ps, (size_t)NS * sizeof(V));
    tl_spec.canon(tmp);
    tl_transient = sv;
    pack(tmp, w);
  }
  return 1;
}

static inline int persist_and_pack(V *s1, V *psb, V **ps_out, uint32_t *w, int sites, int use_rflt) {
  V *ps = persist_slots(s1, psb, sites);
  if (ps_out) *ps_out = ps;
  return pack_canon(ps, w, use_rflt);
}

static void oemit(V *s1) {
  V psb[NS], u[NS];
  uint32_t w[NW ? NW : 1];
  int ok = persist_and_pack(s1, psb, NULL, w, 0, 0);
  fputc('N', ofp);
  if (ok) { unpack(w, u); oslots(u); } else oslots(s1);
  fputc('\n', ofp);
}

static void oracle_start(void) {
  const char *n = getenv("TLAC_ORACLE"), *cmd = getenv("TLAC_ORACLE_CMD");
  if (!n || !*n) return;
  orate = atof(n);
  if (!cmd) { fprintf(stderr, "TLAC_ORACLE needs TLAC_ORACLE_CMD (set by tlac.sh)\n"); exit(2); }
  int fd[2];
  if (pipe(fd)) { perror("pipe"); exit(75); }
  size_t cl = strlen(cmd) + 6;
  char *ec = malloc(cl);
  if (!ec) { perror("malloc"); exit(75); }
  snprintf(ec, cl, "exec %s", cmd);
  signal(SIGCHLD, SIG_DFL);
  fflush(stdout);
  pid_t me = getpid();
  opid = fork();
  if (opid < 0) { perror("fork"); exit(75); }
  if (opid == 0) {
#ifdef __linux__
    prctl(PR_SET_PDEATHSIG, SIGKILL);
#endif
    if (getppid() != me) _exit(75);
    dup2(fd[0], 0);
    close(fd[0]);
    close(fd[1]);
    execl("/bin/sh", "sh", "-c", ec, (char *)NULL);
    _exit(127);
  }
  free(ec);
  close(fd[0]);
  fcntl(fd[1], F_SETFD, FD_CLOEXEC);
  signal(SIGPIPE, SIG_IGN);
  ofp = fdopen(fd[1], "w");
  setvbuf(ofp, NULL, _IOFBF, 1 << 16);
  fputc('H', ofp);
  for (int i = 0; i < NV; i++) fprintf(ofp, "\t%s", tl_spec.varnames[i]);
  fputc('\n', ofp);
  if (tl_spec.nmax > 0) {
    fputs("MH", ofp);
    for (int i = 0; i < tl_spec.nmax; i++) fprintf(ofp, "\t%s", tl_spec.maxnames[i]);
    fputc('\n', ofp);
  }
  if (tl_spec.namax > 0) {
    fputs("AMH", ofp);
    for (int i = 0; i < tl_spec.namax; i++) fprintf(ofp, "\t%s", tl_spec.amaxnames[i]);
    fputc('\n', ofp);
  }
}

static void oracle_disk_sample(void);

static void oracle_end(void) {
  if (!ofp || odone) return;
  odone = 1;
  if (ninit && ninit <= 100000) {
    for (uint64_t i = 0; i < ninit; i++) if (parent[i] != HOLE) { fputc('I', ofp); opacked(states + i * NW); fputc('\n', ofp); }
    fputs("IE\n", ofp);
  }
  if (DISK) {
    oracle_disk_sample();
  } else {
    if (NMAX && bfsdone) {
      for (uint64_t i = 0; i < lvl_lo; i++) {
        if (parent[i] == HOLE) continue;
        fputs("MS", ofp);
        opacked(states + i * NW);
        fputc('\n', ofp);
      }
      for (int k = 0; k < NMAX; k++) {
        uint64_t b = atomic_load(&mx[k].best);
        if (!b) fprintf(ofp, "MX\t%d\t0\t0\n", k);
        else {
          int32_t mv = (int32_t)((uint32_t)(b >> 32) ^ 0x80000000u);
          fprintf(ofp, "MX\t%d\t1\t%d", k, mv);
          opacked(states + (uint64_t)mx[k].ref * NW);
          fputc('\n', ofp);
        }
      }
    }
    if (NAMAX && bfsdone) {
      for (int k = 0; k < NAMAX; k++) {
        if (!amx[k].n) fprintf(ofp, "AMX\t%d\t0\t0\n", k);
        else {
          const amx_ent_t *e = &amx[k].top[0];
          fprintf(ofp, "AMX\t%d\t1\t%lld", k, (long long)e->val);
          opacked(states + (uint64_t)e->from_ix * NW);
          ovals(e->to_box);
          fputc('\n', ofp);
        }
      }
    }
    uint64_t lo = lvl_lo, cnt = 0;
    for (uint64_t i = 0; i < lo; i++) cnt += parent[i] != HOLE;
    double p = cnt ? orate / (double)cnt : 0;
    uint64_t r = (uint64_t)time(NULL) ^ ((uint64_t)getpid() << 32) ^ 0x9e3779b97f4a7c15ull;
    for (uint64_t i = 0; i < lo; i++) {
      if (parent[i] == HOLE) continue;
      r = mix64(r + 0x9e3779b97f4a7c15ull);
      if ((double)(r >> 11) * 0x1.0p-53 >= p) continue;
      V cur[2 * NS], s1[2 * NS];
      unpack(states + i * NW, cur);
      fputc('S', ofp);
      oslots(cur);
      fputc('\n', ofp);
      tl_transient_begin();
      memset(s1, 0xFF, (size_t)(2 * NS) * sizeof(V));
      ocap = 1;
      tl_spec.next(cur, s1);
      ocap = 0;
      fputs(".\n", ofp);
    }
  }
  fflush(stdout);
  fclose(ofp);
  int st = 0;
  while (waitpid(opid, &st, 0) < 0 && errno == EINTR) {}
  if (!WIFEXITED(st) || WEXITSTATUS(st) != 0) {
    if (!WIFEXITED(st) || WEXITSTATUS(st) != 7) printf("Error: oracle failed (status %d)\n", st);
    fflush(stdout);
    _exit(7);
  }
}

static void print_trace_act(int64_t last, uint64_t dlvl, const V *extra_box, const char *act) {
  if (DISK) { dprint_trace_act(last, dlvl, extra_box, act); return; }
  uint64_t len = 0;
  for (int64_t i = last; i >= 0; i = parent[i] == 0xFFFFFFFFu ? -1 : (int64_t)parent[i]) len++;
  int64_t *chain = malloc(sizeof(int64_t) * (len + 1));
  if (!chain) { perror("malloc"); exit(75); }
  uint64_t c = 0;
  for (int64_t i = last; i >= 0; i = parent[i] == 0xFFFFFFFFu ? -1 : (int64_t)parent[i]) chain[c++] = i;
  int k = 1;
  for (uint64_t i = c; i-- > 0;) { print_packed(k, states + (uint64_t)chain[i] * NW, k == 1); k++; }
  if (extra_box) print_vars_act(k, extra_box, 0, act);
  free(chain);
}

static void print_trace(int64_t last, const V *extra) {
  if (DISK) { dprint_trace(last, extra); return; }
  uint64_t len = 0;
  for (int64_t i = last; i >= 0; i = parent[i] == 0xFFFFFFFFu ? -1 : (int64_t)parent[i]) len++;
  int64_t *chain = malloc(sizeof(int64_t) * (len + 1));
  uint64_t c = 0;
  for (int64_t i = last; i >= 0; i = parent[i] == 0xFFFFFFFFu ? -1 : (int64_t)parent[i]) chain[c++] = i;
  int k = 1;
  for (uint64_t i = c; i-- > 0;) { print_packed(k, states + (uint64_t)chain[i] * NW, k == 1); k++; }
  if (extra) print_state(k, extra, 0);
  free(chain);
}

static void mem_stats(void) {
  tl_mem m;
  tl_mem_stats(&m);
  uint64_t ns = distinct(), na = atomic_load(&nalloc), vis = sizeof shards + sizeof vtabs;
  for (uint32_t i = 0; i < NSHARD; i++) {
    vtab_t *t = atomic_load(&vtabs[i]); if (t) vis += vtab_bytes(t->cap);
  }
  double d = ns ? (double)ns : 1.0;
  struct { const char *name; uint64_t b; } r[] = {
    {"value payload", m.payload}, {"value headers", m.headers}, {"heap chunk slack", m.heap - m.payload - m.headers - m.tails}, {"slab chunk tails", m.tails},
    {"value offsets", m.off}, {"intern index", m.index}, {"retired intern tables", m.retired}, {"visited index", vis},
    {"states", na * (uint64_t)NW * 4}, {"parents", na * 4}, {"arenas last expansion", m.ta_cur},
    {"arena peaks summed", m.ta_sum}, {"RSS", m.rss},
  };
  printf("Memory (MB, bytes per state):");
  for (size_t i = 0; i < sizeof r / sizeof r[0]; i++) printf("%s %s %llu %.1f", i ? "," : "", r[i].name, (unsigned long long)(r[i].b >> 20), (double)r[i].b / d);
  printf(", largest arena %llu MB\n", (unsigned long long)(m.ta_max >> 20));
  static const char *kn[] = {"bool", "int", "string", "set", "fcn", "lazy", "model value"};
  uint64_t tv = 0;
  printf("Interned values (count, per state):");
  for (int k = 0; k < 7; k++) { printf(" %s %llu %.3f,", kn[k], (unsigned long long)m.vals[k], (double)m.vals[k] / d); tv += m.vals[k]; }
  printf(" all %llu %.3f, records in slabs %llu, record shapes %llu\n", (unsigned long long)tv, (double)tv / d, (unsigned long long)m.slab, (unsigned long long)m.shapes);
}

static void stats_line(void) {
  printf("%llu states generated, %llu distinct states found, %llu states left on queue.\n",
         (unsigned long long)total_gen(), (unsigned long long)distinct(), (unsigned long long)queued());
  if (getenv("TLAC_MEMSTATS")) mem_stats();
}

static _Noreturn void finish(int code);
static void eflush(int trunc);

static inline int cur_act_id(void) {
#if defined(TLAC_STATS) || defined(TLAC_DUMP_DOT) || defined(TLAC_WORK)
  return tl_act_id;
#else
  return -1;
#endif
}

static inline int amx_nact(void) {
  return tl_spec.nactops > 0 ? tl_spec.nactops : 1;
}

static const char *amx_act_name(int aid) {
  return (tl_spec.actopnames && aid >= 0 && aid < tl_spec.nactops) ? tl_spec.actopnames[aid] : "Next";
}

static void box_persist(const V *s, V *out) {
  int sv = tl_transient;
  tl_transient = 0;
  if (tl_spec.boxall) tl_spec.boxall(s, out);
  else if (NV > 0) memcpy(out, s, (size_t)NV * sizeof(V));
  for (int i = 0; i < NV; i++) out[i] = tl_persist(v_norm(out[i]));
  tl_transient = sv;
}

static void json_str(FILE *f, const char *s) {
  fputc('"', f);
  for (; *s; s++) {
    unsigned char c = (unsigned char)*s;
    if (c == '"' || c == '\\') { fputc('\\', f); fputc(c, f); }
    else if (c == '\b') fputs("\\b", f);
    else if (c == '\f') fputs("\\f", f);
    else if (c == '\n') fputs("\\n", f);
    else if (c == '\r') fputs("\\r", f);
    else if (c == '\t') fputs("\\t", f);
    else if (c < 0x20u) fprintf(f, "\\u%04x", (unsigned)c);
    else fputc(c, f);
  }
  fputc('"', f);
}

static void json_vars(FILE *f, const V *b) {
  fputc('{', f);
  for (int i = 0; i < NV; i++) {
    if (i) fputc(',', f);
    json_str(f, tl_spec.varnames[i]);
    fputc(':', f);
    tl_print_json(f, b[i]);
  }
  fputc('}', f);
}

static void json_state_obj(FILE *f, int idx, const V *b, const char *act) {
  fprintf(f, "{\"state\":%d,\"action\":", idx);
  if (act) json_str(f, act); else fputs("null", f);
  fputs(",\"vars\":", f);
  json_vars(f, b);
  fputc('}', f);
}

static void json_packed_obj(FILE *f, int idx, const uint32_t *w, const char *act) {
  V s[NS ? NS : 1], b[NV ? NV : 1];
  unpack(w, s);
  if (tl_spec.boxall) tl_spec.boxall(s, b);
  else if (NV > 0) memcpy(b, s, (size_t)NV * sizeof(V));
  json_state_obj(f, idx, b, act);
}

static void json_trace_ram(FILE *f, int64_t last, const V *extra_box, const char *act) {
  uint64_t len = 0;
  for (int64_t i = last; i >= 0; i = parent[i] == 0xFFFFFFFFu ? -1 : (int64_t)parent[i]) len++;
  int64_t *chain = malloc(sizeof(int64_t) * (len + 1));
  if (!chain) { perror("malloc"); exit(75); }
  uint64_t c = 0;
  for (int64_t i = last; i >= 0; i = parent[i] == 0xFFFFFFFFu ? -1 : (int64_t)parent[i]) chain[c++] = i;
  fputc('[', f);
  int k = 1;
  for (uint64_t i = c; i-- > 0;) {
    if (k > 1) fputc(',', f);
    json_packed_obj(f, k, states + (uint64_t)chain[i] * NW, k == 1 ? "Initial predicate" : NULL);
    k++;
  }
  if (extra_box) {
    if (k > 1) fputc(',', f);
    json_state_obj(f, k, extra_box, act);
  }
  fputc(']', f);
  free(chain);
}

static void json_trace(FILE *f, int64_t last, uint64_t dlvl, const V *extra_box, const char *act) {
  if (DISK) json_trace_disk(f, last, dlvl, extra_box, act);
  else json_trace_ram(f, last, extra_box, act);
}

static void max_write_json(void) {
  if (!max_json_path || !*max_json_path) return;
  FILE *f = fopen(max_json_path, "wb");
  if (!f) { perror("fopen TLAC_MAX_JSON"); return; }
  int na = amx_nact();
  fprintf(f, "{\"complete\":%s,\"distinct_states\":%llu,\"generated_states\":%llu,\"budget_exceeded\":%s",
          bfsdone ? "true" : "false", (unsigned long long)distinct(), (unsigned long long)total_gen(),
          budget_violated ? "true" : "false");
  if (budget_violated) { fputs(",\"budget_error\":", f); json_str(f, budget_msg); }
  fputs(",\"vars\":[", f);
  for (int i = 0; i < NV; i++) { if (i) fputc(',', f); json_str(f, tl_spec.varnames[i]); }
  fputs("],\"actions\":[", f);
  for (int i = 0; i < tl_spec.nactops; i++) { if (i) fputc(',', f); json_str(f, tl_spec.actopnames[i]); }
  fputs("],\"state_max\":[", f);
  if (DISK) {
    dmax_json(f);
  } else {
    for (int k = 0; k < NMAX; k++) {
      if (k) fputc(',', f);
      uint64_t b = atomic_load(&mx[k].best);
      fputs("{\"name\":", f); json_str(f, tl_spec.maxnames[k]);
      if (mx_has_lim && mx_has_lim[k]) fprintf(f, ",\"limit\":%lld", (long long)mx_lim[k]);
      else fputs(",\"limit\":null", f);
      if (!b) {
        fputs(",\"has_value\":false,\"max\":null,\"exceeded\":false,\"trace\":[]}", f);
      } else {
        int64_t mv = (int32_t)((uint32_t)(b >> 32) ^ 0x80000000u);
        int exc = mx_has_lim && mx_has_lim[k] && mv > mx_lim[k];
        fprintf(f, ",\"has_value\":true,\"max\":%lld,\"exceeded\":%s,\"trace\":", (long long)mv, exc ? "true" : "false");
        json_trace_ram(f, mx[k].ref, NULL, NULL);
        fputc('}', f);
      }
    }
  }
  fputs("],\"action_max\":[", f);
  for (int k = 0; k < NAMAX; k++) {
    if (k) fputc(',', f);
    amx_metric_t *m = &amx[k];
    fputs("{\"name\":", f); json_str(f, tl_spec.amaxnames[k]);
    if (amx_has_lim && amx_has_lim[k]) fprintf(f, ",\"limit\":%lld", (long long)amx_lim[k]);
    else fputs(",\"limit\":null", f);
    if (!m->n) {
      fputs(",\"has_value\":false,\"max\":null,\"action\":null,\"exceeded\":false,\"top_k\":[],\"per_action\":[]}", f);
      continue;
    }
    int exc = amx_has_lim && amx_has_lim[k] && m->top[0].val > amx_lim[k];
    fprintf(f, ",\"has_value\":true,\"max\":%lld,\"action\":", (long long)m->top[0].val);
    json_str(f, amx_act_name(m->top[0].act_id));
    fprintf(f, ",\"exceeded\":%s,\"top_k\":[", exc ? "true" : "false");
    for (int j = 0; j < m->n; j++) {
      if (j) fputc(',', f);
      const amx_ent_t *e = &m->top[j];
      const char *an = amx_act_name(e->act_id);
      fprintf(f, "{\"rank\":%d,\"value\":%lld,\"action\":", j + 1, (long long)e->val);
      json_str(f, an);
      fputs(",\"trace\":", f);
      json_trace(f, e->from_ix, e->dlvl, e->to_box, an);
      fputc('}', f);
    }
    fputs("],\"per_action\":[", f);
    int pf = 0;
    for (int a = 0; a < na; a++) {
      uint64_t cnt = 0;
      int64_t sum = 0;
      for (int t = 0; t < NT; t++) { cnt += amx_tstat[t][k * na + a].count; sum += amx_tstat[t][k * na + a].sum; }
      const amx_act_best_t *ab = &amx_act[k * na + a];
      if (!cnt && !ab->has) continue;
      if (pf++) fputc(',', f);
      const char *an = amx_act_name(a);
      fputs("{\"action\":", f); json_str(f, an);
      fprintf(f, ",\"count\":%llu,\"sum\":%lld,\"mean\":%.6f", (unsigned long long)cnt, (long long)sum, cnt ? (double)sum / (double)cnt : 0.0);
      if (amx_act_has_lim && amx_act_has_lim[k * na + a]) fprintf(f, ",\"limit\":%lld", (long long)amx_act_lim[k * na + a]);
      else fputs(",\"limit\":null", f);
      if (ab->has) {
        int aexc = amx_act_has_lim && amx_act_has_lim[k * na + a] && ab->best.val > amx_act_lim[k * na + a];
        fprintf(f, ",\"max\":%lld,\"exceeded\":%s,\"trace\":", (long long)ab->best.val, aexc ? "true" : "false");
        json_trace(f, ab->best.from_ix, ab->best.dlvl, ab->best.to_box, an);
      } else {
        fputs(",\"max\":null,\"exceeded\":false,\"trace\":[]", f);
      }
      fputc('}', f);
    }
    fputs("]}", f);
  }
  fputc(']', f);
  if (wgraph_json_hook) wgraph_json_hook(f);
  fputs("}\n", f);
  fclose(f);
}

static int amx_better(const amx_ent_t *a, const amx_ent_t *b) {
  if (a->val != b->val) return a->val > b->val;
  if (a->dlvl != b->dlvl) return a->dlvl < b->dlvl;
  if (a->from_ix != b->from_ix) return a->from_ix < b->from_ix;
  if (a->act_id != b->act_id) return a->act_id < b->act_id;
  return a->act_seq < b->act_seq;
}

static int amx_same(const amx_ent_t *a, const amx_ent_t *b) {
  if (a->from_ix != b->from_ix || a->dlvl != b->dlvl || a->act_id != b->act_id) return 0;
  return NV == 0 || memcmp(a->to_box, b->to_box, (size_t)NV * sizeof(V)) == 0;
}

static void amx_record(int k, int a, int64_t val, int64_t from_ix, uint64_t dlvl, const V *tb) {
  int na = amx_nact();
  amx_metric_t *m = &amx[k];
  amx_act_best_t *ab = &amx_act[k * na + a];
  amx_ent_t cand = {val, from_ix, a, tl_actseq, dlvl, (V *)tb};
  int dup = -1;
  for (int j = 0; j < m->n; j++) {
    if (amx_same(&m->top[j], &cand)) { dup = j; break; }
  }
  if (dup >= 0) {
    if (amx_better(&cand, &m->top[dup])) {
      m->top[dup].val = val;
      m->top[dup].act_seq = cand.act_seq;
      while (dup > 0 && amx_better(&m->top[dup], &m->top[dup - 1])) {
        amx_ent_t tmp = m->top[dup];
        m->top[dup] = m->top[dup - 1];
        m->top[dup - 1] = tmp;
        dup--;
      }
      atomic_store_explicit(&m->min_topk, m->top[m->n - 1].val, memory_order_relaxed);
    }
  } else if (m->n < max_topk || amx_better(&cand, &m->top[m->n - 1])) {
    V *cp = malloc((size_t)(NV ? NV : 1) * sizeof(V));
    if (!cp) { perror("malloc"); exit(75); }
    if (NV > 0) memcpy(cp, tb, (size_t)NV * sizeof(V));
    if (m->n == max_topk) {
      free(m->top[m->n - 1].to_box);
      m->n--;
    }
    int pos = m->n++;
    m->top[pos] = cand;
    m->top[pos].to_box = cp;
    while (pos > 0 && amx_better(&m->top[pos], &m->top[pos - 1])) {
      amx_ent_t tmp = m->top[pos];
      m->top[pos] = m->top[pos - 1];
      m->top[pos - 1] = tmp;
      pos--;
    }
    atomic_store_explicit(&m->min_topk, m->top[m->n - 1].val, memory_order_relaxed);
  }
  if (!ab->has || amx_better(&cand, &ab->best)) {
    if (!ab->best.to_box) {
      ab->best.to_box = malloc((size_t)(NV ? NV : 1) * sizeof(V));
      if (!ab->best.to_box) { perror("malloc"); exit(75); }
    }
    if (NV > 0) memcpy(ab->best.to_box, tb, (size_t)NV * sizeof(V));
    ab->best.val = val;
    ab->best.from_ix = from_ix;
    ab->best.act_id = a;
    ab->best.act_seq = cand.act_seq;
    ab->best.dlvl = dlvl;
    ab->has = 1;
    atomic_store_explicit(&ab->best_v, val, memory_order_relaxed);
  }
}

static _Noreturn void violated_budget_state(int k, int64_t val, int64_t lim, int64_t ix, uint64_t dlvl, const V *extra_box) {
  tl_err_lock();
  budget_violated = 1;
  snprintf(budget_msg, sizeof budget_msg, "Budget %s exceeded: %lld > %lld", tl_spec.maxnames[k], (long long)val, (long long)lim);
  printf("Error: %s\n", budget_msg);
  if (extra_box) print_trace_act(ix, dlvl, extra_box, NULL);
  else print_trace(ix, NULL);
  max_write_json();
  mxdone = 1;
  finish(12);
}

static _Noreturn void violated_budget_act(int k, int a, int64_t val, int64_t lim, int64_t from_ix, uint64_t dlvl, const V *tb) {
  eflush(0);
  lock(&mxlk);
  amx_record(k, a, val, from_ix, dlvl, tb);
  unlock(&mxlk);
  tl_err_lock();
  budget_violated = 1;
  const char *an = amx_act_name(a);
  snprintf(budget_msg, sizeof budget_msg, "Budget %s exceeded: %lld > %lld (action %s)", tl_spec.amaxnames[k], (long long)val, (long long)lim, an);
  printf("Error: %s\n", budget_msg);
  print_trace_act(from_ix, dlvl, tb, an);
  max_write_json();
  mxdone = 1;
  finish(12);
}

static void parse_max_opts(void) {
  const char *tk = getenv("TLAC_MAX_TOPK");
  if (tk && *tk) {
    int v = atoi(tk);
    if (v < 1) v = 1;
    if (v > 64) v = 64;
    max_topk = v;
  }
  max_json_path = getenv("TLAC_MAX_JSON");
  int na = amx_nact();
  if (NAMAX > 0) {
    amx = calloc((size_t)NAMAX, sizeof(amx_metric_t));
    amx_act = calloc((size_t)NAMAX * (size_t)na, sizeof(amx_act_best_t));
    amx_tstat = calloc((size_t)NT, sizeof(amx_act_tstat_t *));
    if (!amx || !amx_act || !amx_tstat) { perror("calloc"); exit(75); }
    for (int k = 0; k < NAMAX; k++) {
      atomic_init(&amx[k].min_topk, INT64_MIN);
      amx[k].top = calloc((size_t)max_topk, sizeof(amx_ent_t));
      if (!amx[k].top) { perror("calloc"); exit(75); }
    }
    for (int i = 0; i < NAMAX * na; i++) atomic_init(&amx_act[i].best_v, INT64_MIN);
    for (int t = 0; t < NT; t++) {
      amx_tstat[t] = calloc((size_t)NAMAX * (size_t)na, sizeof(amx_act_tstat_t));
      if (!amx_tstat[t]) { perror("calloc"); exit(75); }
    }
  }
  const char *lim = getenv("TLAC_MAX_LIMIT");
  if (!lim || !*lim) return;
  if (NMAX > 0) {
    mx_lim = calloc((size_t)NMAX, sizeof(int64_t));
    mx_has_lim = calloc((size_t)NMAX, sizeof(uint8_t));
  }
  if (NAMAX > 0) {
    amx_lim = calloc((size_t)NAMAX, sizeof(int64_t));
    amx_has_lim = calloc((size_t)NAMAX, sizeof(uint8_t));
    amx_act_lim = calloc((size_t)NAMAX * (size_t)na, sizeof(int64_t));
    amx_act_has_lim = calloc((size_t)NAMAX * (size_t)na, sizeof(uint8_t));
  }
  char *dup = strdup(lim);
  if (!dup) { perror("strdup"); exit(75); }
  char *p = dup;
  while (*p) {
    while (*p == ' ' || *p == '\t' || *p == ',') p++;
    if (!*p) break;
    char *end = strchr(p, ',');
    if (end) *end = '\0';
    char *col = strchr(p, ':');
    if (!col) { fprintf(stderr, "invalid TLAC_MAX_LIMIT entry: %s\n", p); exit(2); }
    *col = '\0';
    char *ep = NULL;
    long long v = strtoll(col + 1, &ep, 10);
    if (!ep || ep == col + 1 || *ep) { fprintf(stderr, "invalid TLAC_MAX_LIMIT value: %s\n", col + 1); exit(2); }
    char *at = strchr(p, '@');
    if (at) {
      *at = '\0';
      const char *mn = p, *an = at + 1;
      int mk = -1, ak = -1;
      for (int k = 0; k < NAMAX; k++) if (strcmp(tl_spec.amaxnames[k], mn) == 0) { mk = k; break; }
      for (int a = 0; a < tl_spec.nactops; a++) if (strcmp(tl_spec.actopnames[a], an) == 0) { ak = a; break; }
      if (mk < 0 || ak < 0) { fprintf(stderr, "unknown TLAC_MAX_LIMIT target: %s@%s\n", mn, an); exit(2); }
      amx_act_lim[mk * na + ak] = (int64_t)v;
      amx_act_has_lim[mk * na + ak] = 1;
    } else {
      int matched = 0;
      for (int k = 0; k < NMAX; k++) if (strcmp(tl_spec.maxnames[k], p) == 0) { mx_lim[k] = (int64_t)v; mx_has_lim[k] = 1; matched = 1; }
      for (int k = 0; k < NAMAX; k++) if (strcmp(tl_spec.amaxnames[k], p) == 0) { amx_lim[k] = (int64_t)v; amx_has_lim[k] = 1; matched = 1; }
      if (!matched) { fprintf(stderr, "unknown TLAC_MAX_LIMIT metric: %s\n", p); exit(2); }
    }
    p = end ? end + 1 : col + strlen(col + 1) + 1;
  }
  free(dup);
}

static void max_eval(const V *s, int64_t ix) {
  int64_t r[NMAX];
  PHC(PH_MAX, s, (tl_spec.maxv((V *)s, r), 0));
  for (int k = 0; k < NMAX; k++) {
    uint64_t p = ((uint64_t)((uint32_t)r[k] ^ 0x80000000u) << 32) | (uint32_t)~(uint64_t)ix;
    if (p > atomic_load_explicit(&mx[k].best, memory_order_relaxed)) {
      lock(&mxlk);
      if (p > atomic_load_explicit(&mx[k].best, memory_order_relaxed)) {
        mx[k].ref = ix;
        atomic_store_explicit(&mx[k].best, p, memory_order_relaxed);
      }
      unlock(&mxlk);
    }
    if (mx_has_lim && mx_has_lim[k] && r[k] > mx_lim[k]) violated_budget_state(k, r[k], mx_lim[k], ix, 0, NULL);
  }
}

static void amax_eval_vals(V *s0, V *ps, int64_t from_ix, uint64_t dlvl, int64_t *r_out) {
  int64_t r[NAMAX];
  uint64_t m = TL_MARK();
  PHC(PH_AMAX, ps, (tl_spec.amaxv(s0, ps, r), 0));
  TL_REL0(m);
  if (r_out) memcpy(r_out, r, (size_t)NAMAX * sizeof(int64_t));
  int na = amx_nact();
  int aid = cur_act_id();
  int a = (aid >= 0 && aid < na) ? aid : 0;
  V tb[NV ? NV : 1];
  int boxed = 0;
  for (int k = 0; k < NAMAX; k++) {
    amx_tstat[tid][k * na + a].count++;
    amx_tstat[tid][k * na + a].sum += r[k];
    int glim = amx_has_lim && amx_has_lim[k] && r[k] > amx_lim[k];
    int alim = amx_act_has_lim && amx_act_has_lim[k * na + a] && r[k] > amx_act_lim[k * na + a];
    if (glim || alim) {
      if (!boxed) { box_persist(ps, tb); boxed = 1; }
      violated_budget_act(k, a, r[k], glim ? amx_lim[k] : amx_act_lim[k * na + a], from_ix, dlvl, tb);
    }
    amx_metric_t *mm = &amx[k];
    amx_act_best_t *ab = &amx_act[k * na + a];
    int need_top = mm->n < max_topk || r[k] >= atomic_load_explicit(&mm->min_topk, memory_order_relaxed);
    int need_act = !ab->has || r[k] >= atomic_load_explicit(&ab->best_v, memory_order_relaxed);
    if (!need_top && !need_act) continue;
    if (!boxed) { box_persist(ps, tb); boxed = 1; }
    lock(&mxlk);
    amx_record(k, a, r[k], from_ix, dlvl, tb);
    unlock(&mxlk);
  }
}

static void amax_print_body(void) {
  int na = amx_nact();
  for (int k = 0; k < NAMAX; k++) {
    amx_metric_t *m = &amx[k];
    if (!m->n) continue;
    for (int j = 0; j < m->n; j++) {
      const amx_ent_t *e = &m->top[j];
      const char *an = amx_act_name(e->act_id);
      if (j == 0) printf("Maximum of %s: %lld (action %s)%s\n", tl_spec.amaxnames[k], (long long)e->val, an, bfsdone ? "" : " (lower bound)");
      else printf("Rank %d of %s: %lld (action %s)\n", j + 1, tl_spec.amaxnames[k], (long long)e->val, an);
      print_trace_act(e->from_ix, e->dlvl, e->to_box, an);
    }
    if (tl_spec.nactops > 0) {
      for (int a = 0; a < na; a++) {
        uint64_t cnt = 0;
        int64_t sum = 0;
        for (int t = 0; t < NT; t++) { cnt += amx_tstat[t][k * na + a].count; sum += amx_tstat[t][k * na + a].sum; }
        const amx_act_best_t *ab = &amx_act[k * na + a];
        if (!cnt && !ab->has) continue;
        printf("Action work %s: %s max=%lld count=%llu mean=%.3f\n", tl_spec.amaxnames[k], amx_act_name(a),
               (long long)(ab->has ? ab->best.val : 0), (unsigned long long)cnt, cnt ? (double)sum / (double)cnt : 0.0);
      }
    }
  }
}

static void max_print(void) {
  if (mxdone) return;
  mxdone = 1;
  if (DISK) {
    dmax_print();
    if (NAMAX) { lock(&mxlk); amax_print_body(); unlock(&mxlk); }
    max_write_json();
    return;
  }
  lock(&mxlk);
  for (int k = 0; k < NMAX; k++) {
    uint64_t b = atomic_load(&mx[k].best);
    if (!b) continue;
    printf("Maximum of %s: %d%s\n", tl_spec.maxnames[k], (int32_t)((uint32_t)(b >> 32) ^ 0x80000000u), bfsdone ? "" : " (lower bound)");
    print_trace(mx[k].ref, NULL);
  }
  if (NAMAX) amax_print_body();
  unlock(&mxlk);
  max_write_json();
}

static _Noreturn void finish(int code) {
  atomic_store(&halt, 1);
#ifdef TLAC_DUMP_DOT
  dot_stop(in_search);
#endif
  if (code != 143) oracle_end();
  else if (opid > 0) kill(opid, SIGKILL);
  if (NMAX || NAMAX) max_print();
  stats_line();
#ifdef TLAC_COUNT
  tl_cnt_report(distinct());
#endif
#ifdef TLAC_STATS
  act_stats_report();
#endif
  double t = elapsed();
  if (DISK) dfinish();
  printf("Finished in %.2fs (%.0f distinct states/s, %d threads)\n", t, t > 0 ? (double)distinct() / t : 0.0, NT);
  fflush(stdout);
  _exit(code);
}

static __thread jmp_buf ser_jb;
static void ser_abort(int code) { (void)code; longjmp(ser_jb, 1); }

static int read_replay_sidecar(char *buf, size_t cap, char *fld[10]) {
  char exe[4096];
  ssize_t n = readlink("/proc/self/exe", exe, sizeof exe - 8);
  if (n <= 0) return 0;
  memcpy(exe + n, ".replay", 8);
  FILE *f = fopen(exe, "r");
  if (!f) return 0;
  size_t r = fread(buf, 1, cap - 1, f);
  fclose(f);
  buf[r] = 0;
  char *p = buf;
  for (int i = 0; i < 10; i++) {
    if (!p) return 0;
    fld[i] = p;
    char *nl = strchr(p, '\n');
    p = nl ? (*nl = 0, nl + 1) : NULL;
  }
  return 1;
}

static int64_t mono_ms(void) {
  struct timespec ts;
  clock_gettime(CLOCK_MONOTONIC, &ts);
  return (int64_t)ts.tv_sec * 1000 + ts.tv_nsec / 1000000;
}

static int invoke_replay(char *fld[10], const char *body, size_t blen, char **out_resp) {
  int pin[2], pout[2];
  if (pipe(pin) < 0) return 125;
  if (pipe(pout) < 0) { close(pin[0]); close(pin[1]); return 125; }
  pid_t pid = fork();
  if (pid < 0) { close(pin[0]); close(pin[1]); close(pout[0]); close(pout[1]); return 125; }
  if (pid == 0) {
    dup2(pin[0], 0); dup2(pout[1], 1);
    int dn = open("/dev/null", O_WRONLY);
    if (dn >= 0) { dup2(dn, 2); if (dn > 2) close(dn); }
    close(pin[0]); close(pin[1]); close(pout[0]); close(pout[1]);
    if (ofp) close(fileno(ofp));
    execl(fld[0], fld[0], "--replay", fld[1], fld[2], fld[3], fld[4], fld[5], fld[6], fld[7], fld[8], fld[9], (char *)NULL);
    execlp("java", "java", "-Xss16m", "-cp", fld[5], "TlacReplay", fld[6], fld[7], fld[8], fld[3], fld[9], (char *)NULL);
    _exit(127);
  }
  close(pin[0]); close(pout[1]);
  fcntl(pin[1], F_SETFL, O_NONBLOCK);
  fcntl(pout[0], F_SETFL, O_NONBLOCK);
  const char *tms_e = getenv("TLAC_REPLAY_TIMEOUT_MS");
  const char *te = getenv("TLAC_REPLAY_TIMEOUT");
  int64_t tms = (tms_e && atoi(tms_e) > 0) ? (int64_t)atoi(tms_e)
              : (te && atoi(te) > 0) ? (int64_t)atoi(te) * 1000 : 30000;
  int64_t deadline = mono_ms() + tms;
  int in_fd = pin[1], out_fd = pout[0];
  size_t off = 0, cap = 4096, len = 0;
  char *resp = malloc(cap);
  int timed_out = 0;
  if (blen == 0) { close(in_fd); in_fd = -1; }
  while (in_fd >= 0 || out_fd >= 0) {
    int64_t rem = deadline - mono_ms();
    if (rem <= 0) { timed_out = 1; break; }
    struct pollfd pf[2];
    int nf = 0, ii = -1, oi = -1;
    if (in_fd >= 0) { ii = nf; pf[nf++] = (struct pollfd){in_fd, POLLOUT, 0}; }
    if (out_fd >= 0) { oi = nf; pf[nf++] = (struct pollfd){out_fd, POLLIN, 0}; }
    int pr = poll(pf, (nfds_t)nf, rem > 1000 ? 1000 : (int)rem);
    if (pr < 0) { if (errno == EINTR) continue; break; }
    if (pr == 0) continue;
    if (ii >= 0 && pf[ii].revents) {
      if (pf[ii].revents & (POLLERR | POLLHUP | POLLNVAL)) {
        close(in_fd); in_fd = -1;
      } else if (pf[ii].revents & POLLOUT) {
        ssize_t w = write(in_fd, body + off, blen - off);
        if (w > 0) {
          off += (size_t)w;
          if (off >= blen) { close(in_fd); in_fd = -1; }
        } else if (w < 0 && errno != EAGAIN && errno != EWOULDBLOCK && errno != EINTR) {
          close(in_fd); in_fd = -1;
        }
      }
    }
    if (oi >= 0 && pf[oi].revents) {
      if (pf[oi].revents & (POLLIN | POLLHUP | POLLERR)) {
        if (resp && len + 4096 > cap) {
          char *nb = realloc(resp, cap *= 2);
          if (!nb) { free(resp); resp = NULL; }
          else resp = nb;
        }
        char sink[4096];
        ssize_t r = resp ? read(out_fd, resp + len, cap - len - 1) : read(out_fd, sink, sizeof sink);
        if (r > 0) {
          if (resp) len += (size_t)r;
        } else if (r == 0 || (r < 0 && errno != EAGAIN && errno != EWOULDBLOCK && errno != EINTR)) {
          close(out_fd); out_fd = -1;
        }
      } else if (pf[oi].revents & POLLNVAL) {
        close(out_fd); out_fd = -1;
      }
    }
  }
  if (in_fd >= 0) close(in_fd);
  if (out_fd >= 0) close(out_fd);
  int st = 0;
  if (timed_out) {
    kill(pid, SIGKILL);
    while (waitpid(pid, &st, 0) < 0 && errno == EINTR) {}
    free(resp);
    *out_resp = NULL;
    return 124;
  }
  for (;;) {
    pid_t wp = waitpid(pid, &st, WNOHANG);
    if (wp == pid) break;
    if (wp < 0) { if (errno == EINTR) continue; break; }
    int64_t rem = deadline - mono_ms();
    if (rem <= 0) {
      kill(pid, SIGKILL);
      while (waitpid(pid, &st, 0) < 0 && errno == EINTR) {}
      free(resp);
      *out_resp = NULL;
      return 124;
    }
    poll(NULL, 0, rem > 10 ? 10 : (int)rem);
  }
  if (resp) resp[len] = 0;
  *out_resp = resp;
  return WIFEXITED(st) ? WEXITSTATUS(st) : 125;
}

static void replay_nested(int code) { if (ocap == 3) longjmp(rjb, code == 255 ? 255 : code == 14 ? 14 : 75); }

static void replay_emit(V *s0, V *s1, int chk) {
  tstat[tid].gen++;
  uint64_t rk = cur_succ++;
  if (chk) for (int i = 0; i < NS; i++) if (s1[i] == VNONE) longjmp(rjb, 75);
  int unseen = 1;
  V psb[NS];
  V *ps = persist_slots(s1, psb, 0);
  if (!tl_spec.cons || (cons_ph(s1) && acons_ph(s0, s1))) {
    uint32_t w[NW ? NW : 1];
    w[0] = 0;
    if (!pack_canon(ps, w, 0)) longjmp(rjb, 1);
    if (DISK) { unseen = rk >= dunn || dun[rk]; if (unseen && rk > dk) dshow++; }
    else {
      int isnew;
      int64_t idx;
      if (tl_spec.view) {
        uint64_t vm = TL_MARK();
        V vw = tl_persist(v_norm(PHC(PH_VIEW, ps, tl_spec.view(ps))));
        TL_REL0(vm);
        idx = insert_view(w, vw, (uint32_t)head_ix, &isnew);
      } else {
        idx = insert(w, (uint32_t)head_ix, &isnew);
      }
      unseen = isnew;
      for (uint32_t i = 0; i < rnlate && !unseen; i++)
        if (rlate[i] == (uint64_t)idx && !rseen[i]) { rseen[i] = 1; tstat[tid].nnew++; unseen = 1; }
    }
  }
  if (unseen && tl_spec.ninv && PHC(PH_INV, ps, tl_spec.inv(ps)) >= 0) longjmp(rjb, 1);
  if (tl_spec.nact && PHC(PH_ACT, s1, tl_spec.act(s0, s1)) >= 0) longjmp(rjb, 1);
}

static void inv_replay(void) {
  V cur[2 * NS], s1[2 * NS];
  uint64_t p = head_ix;
  const uint32_t *pw = DISK ? dreplay_prep(p) : states + p * NW;
  if (!DISK && rnlate) { tstat[tid].nnew -= rnlate; memset(rseen, 0, rnlate); }
  int sv = ocap;
  ocap = 3;
  tl_nested_hook = replay_nested;
  int r = setjmp(rjb);
#ifdef TLAC_LAZY_FCN
  if (r != 0) { tl_keep_lazy = 0; tl_no_cache = 0; }
#endif
  if (r == 0) {
    tl_transient_begin();
    unpack(pw, cur);
    cur_succ = 0;
    memset(s1, 0xFF, (size_t)(2 * NS) * sizeof(V));
    tl_phase = PH_NEXT;
    tl_spec.next(cur, s1);
  }
  tl_nested_hook = NULL;
  ocap = sv;
  tl_phase = PH_INV;
}

static void init_live_replay(void) {
  V s0[2 * NS];
  int sv = ocap;
  ocap = 3;
  init_replaying = 1;
  tl_nested_hook = replay_nested;
  int r = setjmp(rjb);
#ifdef TLAC_LAZY_FCN
  if (r != 0) { tl_keep_lazy = 0; tl_no_cache = 0; tl_in_init = 0; }
#endif
  if (r == 0) {
    tl_unassigned(s0, NS);
    tl_phase = PH_INIT;
    tl_spec.init(s0);
  }
  tl_nested_hook = NULL;
  init_replaying = 0;
  ocap = sv;
  tl_phase = PH_LIVEINIT;
}

static _Noreturn void finish_error(int rc, int is_so) {
  stats_line();
  fflush(stdout);
  if (is_so) oracle_abort();
  else {
    if (ofp && !odone && !tl_oskip && (in_search || !bfsdone)) {
      fputc('E', ofp);
      if (tl_phase == PH_MAX && tl_phstate) oslots(tl_phstate);
      else if (in_search) opacked(DISK ? dread_state(head_ix) : states + head_ix * NW);
      fputc('\n', ofp);
    }
    oracle_end();
  }
  _exit(rc);
}

static _Noreturn void handle_error(int code, const char *msg, int local, int is_so) {
  static int busy;
  if (busy) _exit(75);
  busy = 1;
  tl_flush_hook = NULL;
  volatile int vcode = code;
  atomic_store(&halt, 1);
  int act_tr = 0;
  if (in_search && !is_so && tl_phase == PH_ACT && tl_phstate)
    act_tr = act_trunc((int64_t)head_ix, tl_phstate);
  int inv_tr = 0;
  if (in_search && !is_so && tl_phase == PH_INV && tl_phstate)
    inv_tr = ((uint64_t)head_ix == trunc_ix && vact == trunc_act) || (!BATCH && !DISK && act_trunc((int64_t)head_ix, tl_phstate));
  int c_show_tr = in_search && !is_so && tl_phase != PH_LIVE && tl_phase != PH_ACONS && tl_phase != PH_CONS && tl_phase != PH_VIEW && tl_phase != PH_MAX && tl_phase != PH_AMAX;
  int c_show_s1 = c_show_tr && tl_phstate && (tl_phase == PH_INCOMP || (tl_phase == PH_INV && !inv_tr) || (tl_phase == PH_ACT && !act_tr));
  int timed_out = 0;
  const char *nr = getenv("TLAC_NO_REPLAY");
  char sc_buf[8192], *fld[10];
  if (!local && !(nr && *nr) && read_replay_sidecar(sc_buf, sizeof sc_buf, fld)) {
    char *body = NULL; size_t blen = 0;
    FILE *rf = open_memstream(&body, &blen);
    if (rf) {
      fprintf(rf, "H");
      for (int i = 0; i < NV; i++) fprintf(rf, "\t%s", tl_spec.varnames[i]);
      fprintf(rf, "\nP\t%d\t%d\t%d\n", tl_phase, in_search ? 1 : 0, is_so);
      if (tl_phase == PH_MAX && NMAX > 0) {
        fputc('M', rf);
        for (int i = 0; i < NMAX; i++) fprintf(rf, "\t%s", tl_spec.maxnames[i]);
        fputc('\n', rf);
      }
      if (tl_phase == PH_AMAX && NAMAX > 0) {
        fputs("AM", rf);
        for (int i = 0; i < NAMAX; i++) fprintf(rf, "\t%s", tl_spec.amaxnames[i]);
        fputc('\n', rf);
      }
      void (*sv_nh)(int) = tl_nested_hook;
      tl_nested_hook = ser_abort;
      if (tl_phase == PH_MAX) {
        if (tl_phstate) {
          if (!setjmp(ser_jb)) { fputc('0', rf); fslots(rf, tl_phstate); fputc('\n', rf); }
#ifdef TLAC_LAZY_FCN
          else { tl_keep_lazy = 0; tl_no_cache = 0; }
#endif
        }
      } else if (in_search) {
        if (!setjmp(ser_jb)) {
          V cur[NS];
          unpack(DISK ? dread_state(head_ix) : states + head_ix * NW, cur);
          fputc('0', rf); fslots(rf, cur); fputc('\n', rf);
        }
#ifdef TLAC_LAZY_FCN
        else { tl_keep_lazy = 0; tl_no_cache = 0; }
#endif
      } else if (!is_so && tl_phstate && tl_phase != PH_CONST && tl_phase != PH_INIT && tl_phase != PH_NONE) {
        if (!setjmp(ser_jb)) { fputc('0', rf); fslots(rf, tl_phstate); fputc('\n', rf); }
#ifdef TLAC_LAZY_FCN
        else { tl_keep_lazy = 0; tl_no_cache = 0; }
#endif
      }
      if (in_search && !is_so && tl_phstate &&
          (tl_phase == PH_INV || tl_phase == PH_ACT || tl_phase == PH_ACONS || tl_phase == PH_CONS || tl_phase == PH_VIEW || tl_phase == PH_AMAX)) {
        if (!setjmp(ser_jb)) { fputc('1', rf); fslots(rf, tl_phstate); fputc('\n', rf); }
#ifdef TLAC_LAZY_FCN
        else { tl_keep_lazy = 0; tl_no_cache = 0; }
#endif
      }
      tl_nested_hook = sv_nh;
      fclose(rf);
    }
    if (body) {
      char *resp = NULL;
      int rrc = invoke_replay(fld, body, blen, &resp);
      free(body);
      if (rrc == 126) {
        free(resp);
        printf("Error: internal error: C errored where TLC did not\n");
        fflush(stdout);
        oracle_abort();
        _exit(6);
      }
      if (rrc == 124) timed_out = 1;
      if (rrc != 124 && rrc != 125 && rrc != 127 && resp && strncmp(resp, "META ", 5) == 0) {
        int osk = 0;
        sscanf(resp, "META %d", &osk);
        char *nl = strchr(resp, '\n'), *p1 = nl ? nl + 1 : "";
        char *sep = strstr(p1, "\x1e\n"), *p3 = sep ? sep + 2 : "";
        size_t p1len = sep ? (size_t)(sep - p1) : strlen(p1);
        if (p1len) {
          fwrite(p1, 1, p1len, stdout);
          if (c_show_tr) {
            printf("Error: The behavior up to this point is:\n");
            print_trace((int64_t)head_ix, c_show_s1 ? tl_phstate : NULL);
          }
          if (*p3) fputs(p3, stdout);
          if (in_search && tl_phase == PH_INV) {
            if (!is_so) inv_replay();
            else if (!DISK && rnlate) tstat[tid].nnew -= rnlate;
          } else if (!in_search && tl_phase == PH_LIVEINIT && !is_so) {
            init_live_replay();
          }
          if (osk) tl_oskip = 1;
          free(resp);
          finish_error(rrc, is_so);
        }
      }
      free(resp);
    }
  }
  if (local) printf("Error: %s\n", msg);
  else if (timed_out) printf("Error: %s (replay timed out)\n", msg);
  else printf("Error: %s (replay unavailable)\n", msg);
  if (c_show_tr) {
    printf("Error: The behavior up to this point is:\n");
    print_trace((int64_t)head_ix, c_show_s1 ? tl_phstate : NULL);
  }
  if (in_search && tl_phase == PH_INV) {
    if (!is_so) inv_replay();
    else if (!DISK && rnlate) tstat[tid].nnew -= rnlate;
  } else if (!in_search && tl_phase == PH_LIVEINIT && !is_so) {
    init_live_replay();
  }
  int c = vcode;
  finish_error(local ? (c > 0 && c != 175 && c != 256 ? c : 75) : (c == 14 ? 14 : 75), is_so);
}

static void on_error(int code, const char *msg, int local) {
  handle_error(code, msg, local, 0);
}

static _Noreturn void tl_fail_so(void) {
  if (tl_flush_hook) tl_flush_hook();
  tl_err_lock();
  fflush(stdout);
  handle_error(75, "StackOverflowError", 0, 1);
}

static _Noreturn void violated_inv(int k, int64_t idx, const V *extra) {
  tl_err_lock();
  int tr = ((uint64_t)idx == trunc_ix && vact == trunc_act) || (!BATCH && !DISK && extra && idx >= 0 && act_trunc(idx, extra));
  printf("Error: Invariant %s is violated.\n", tl_spec.invnames[k]);
  printf("Error: The behavior up to this point is:\n");
  print_trace(idx, tr ? NULL : extra);
  if (ofp && !odone) { fprintf(ofp, "V\t%d", k); oslots(extra); fputc('\n', ofp); }
  finish(12);
}

static __thread V *ap_want;
static __thread uint32_t ap_match_act;

static void ap_nested(int code) {
  int c = code == 255 ? 255 : code == 14 ? 14 : 75;
  longjmp(rjb, ap_match_act && ap_match_act < tl_actseq ? 2 : c);
}

static void ap_emit(V *s1, int chk) {
  if (chk) for (int i = 0; i < NS; i++) if (s1[i] == VNONE) return;
  if (ap_match_act && ap_match_act < tl_actseq) longjmp(rjb, 2);
  V b[NV];
  if (tl_spec.boxall) tl_spec.boxall(s1, b);
  else memcpy(b, s1, (size_t)NV * sizeof(V));
  for (int i = 0; i < NV; i++) if (tl_persist(v_norm(b[i])) != ap_want[i]) return;
  if (!ap_match_act) ap_match_act = tl_actseq;
}

static int act_trunc(int64_t from, const V *to) {
  V want[NV], cur[2 * NS], s1[2 * NS];
  if (tl_spec.boxall) tl_spec.boxall(to, want);
  else memcpy(want, to, (size_t)NV * sizeof(V));
  for (int i = 0; i < NV; i++) want[i] = tl_persist(v_norm(want[i]));
  const uint32_t *pw = DISK ? dread_state((uint64_t)from) : states + (uint64_t)from * NW;
  uint64_t m = TL_MARK();
  int sv_ocap = ocap, sv_ph = tl_phase;
  void (*sv_nh)(int) = tl_nested_hook;
  void (*sv_fh)(void) = tl_flush_hook;
  uint32_t sv_aseq = tl_actseq;
  ap_want = want;
  ap_match_act = 0;
  ocap = 4;
  tl_nested_hook = ap_nested;
  tl_flush_hook = NULL;
  int r = setjmp(rjb);
#ifdef TLAC_LAZY_FCN
  if (r != 0) { tl_keep_lazy = 0; tl_no_cache = 0; }
#endif
  if (r == 0) {
    unpack(pw, cur);
    memset(s1, 0xFF, (size_t)(2 * NS) * sizeof(V));
    tl_actseq = 0;
    tl_ep_reset();
    tl_phase = PH_NEXT;
    tl_spec.next(cur, s1);
  }
  tl_nested_hook = sv_nh;
  tl_flush_hook = sv_fh;
  ocap = sv_ocap;
  tl_phase = sv_ph;
  tl_actseq = sv_aseq;
  ap_want = NULL;
  TL_REL0(m);
  return r == 2 ? 0 : r;
}

static _Noreturn void violated_act(int k, int64_t from, const V *to) {
  tl_err_lock();
  int tr = act_trunc(from, to);
  printf("Error: Action property %s is violated.\n", tl_spec.actnames[k]);
  printf("Error: The behavior up to this point is:\n");
  print_trace(from, tr ? NULL : to);
  if (ofp && !odone) { fprintf(ofp, "A\t%d", k); opacked(DISK ? dread_state((uint64_t)from) : states + (uint64_t)from * NW); oslots(to); fputc('\n', ofp); }
  finish(13);
}

static inline uint64_t calc_chunk(uint64_t n) {
  uint64_t c = n / ((uint64_t)NT * 4u);
  if (c < 1u) c = 1u;
  if (c > 256u) c = 256u;
  return c;
}

static void eflush(int trunc);

static _Noreturn void outside(const V *s, int init, int out) {
  if (!init) eflush(0);
  V b[NV];
  tl_spec.boxall(s, b);
  if (!out) {
    if (tl_spec.view) {
      uint64_t vm = TL_MARK();
      (void)tl_persist(v_norm(PHC(PH_VIEW, s, tl_spec.view((V *)s))));
      TL_REL0(vm);
    }
    tstat[tid].nnew++;
    dshow += DISK;
  }
  rnlate = 0;
  int k = PHC(PH_INV, s, tl_spec.invb(b));
  if (k < 0) tl_fail(75, "a state outside the types derived from the invariants satisfies the invariants");
  tl_err_lock();
  if (ofp && !odone) { fprintf(ofp, "V\t%d", k); ovals(b); fputc('\n', ofp); }
  if (init) {
    printf("Error: Invariant %s is violated by the initial state:\n", tl_spec.invnames[k]);
    print_vars(0, b, 1);
    finish(12);
  }
  printf("Error: Invariant %s is violated.\n", tl_spec.invnames[k]);
  printf("Error: The behavior up to this point is:\n");
  print_trace((int64_t)head_ix, NULL);
  uint64_t len = DISK ? (uint64_t)dtl + 1 : 0;
  if (!DISK) for (int64_t i = (int64_t)head_ix; i >= 0; i = parent[i] == 0xFFFFFFFFu ? -1 : (int64_t)parent[i]) len++;
  print_vars((int)len + 1, b, 0);
  finish(12);
}

static __attribute__((noinline)) void bflush_invc(const uint64_t *nw_ix, const uint32_t *nact, uint32_t nn, int nw) {
  uint64_t hx = head_ix;
#ifdef TLAC_LAZY_FCN
  int sv_al = tl_any_lazy;
  uint64_t sv_lm = tl_lazy_min;
  tl_any_lazy = 0;
  tl_lazy_min = UINT64_MAX;
#endif
  for (uint32_t i = 0; i < nn; i++) {
    V st[2 * NS], pst[2 * NS];
    uint64_t ix = nw_ix[i];
    uint32_t par = parent[ix];
    unpack(states + ix * (uint64_t)nw, st);
    head_ix = par;
    rlate = nw_ix + i + 1;
    rnlate = nn - 1 - i;
    vact = nact[i];
    uint64_t m = TL_MARK();
    int k;
    if (par != 0xFFFFFFFFu && (!tl_spec.nsym || parent[par] != 0xFFFFFFFFu)) {
      unpack(states + (uint64_t)par * (uint64_t)nw, pst);
      k = PHC(PH_INV, st, tl_spec.invc(st, pst));
    } else {
      k = PHC(PH_INV, st, tl_spec.inv(st));
    }
    if (k >= 0) { tstat[tid].nnew -= nn - 1 - i; violated_inv(k, (int64_t)par, st); }
    if (NMAX) max_eval(st, (int64_t)ix);
    TL_REL0(m);
  }
#ifdef TLAC_LAZY_FCN
  tl_any_lazy = sv_al;
  tl_lazy_min = sv_lm;
#endif
  head_ix = hx;
}

static inline __attribute__((always_inline)) void bflush_nw(int nw) {
  uint32_t n = bn;
  if (!n) return;
  bn = 0;
  vtab_t *tb[BK];
  for (uint32_t i = 0; i < n; i++) {
    uint64_t h = bh[i];
    tb[i] = atomic_load_explicit(&vtabs[(h >> 40) & (NSHARD - 1)], memory_order_acquire);
    if (tb[i]) {
      uint64_t j = h & (tb[i]->cap - 1);
      __builtin_prefetch((const void *)&tb[i]->fp[j]);
      __builtin_prefetch((const void *)&tb[i]->tab[j]);
    }
  }
  for (uint32_t i = 0; i < n; i++) {
    if (!tb[i]) continue;
    uint64_t h = bh[i], j = h & (tb[i]->cap - 1);
    if (atomic_load_explicit(&tb[i]->fp[j], memory_order_relaxed) == (uint8_t)(0x80u | (h >> 57)))
      __builtin_prefetch(states + (uint64_t)(atomic_load_explicit(&tb[i]->tab[j], memory_order_relaxed) - 1) * (uint64_t)nw);
  }
  uint64_t nw_ix[BK];
  uint32_t nact[BK], nn = 0;
  for (uint32_t i = 0; i < n; i++) {
    const uint32_t *w = bw + (size_t)i * (size_t)nw;
    uint64_t h = bh[i], slot = 0;
    if (tb[i] && vprobe_nw(tb[i], w, h, &slot, nw) >= 0) continue;
    if (__builtin_expect(ch_cur == ch_end, 0)) alloc_chunk();
    atomic_int *lk = &shards[(h >> 40) & (NSHARD - 1)].lk;
    int isnew;
    lock(lk);
    int64_t r = insert_locked_nw(w, h, bpr[i], tb[i], slot, &isnew, nw);
    unlock(lk);
    if (isnew) { nact[nn] = bact[i]; nw_ix[nn++] = (uint64_t)r; }
  }
  if (!nn || !(tl_spec.ninv || NMAX)) return;
  if (tl_spec.invc) { bflush_invc(nw_ix, nact, nn, nw); return; }
  uint64_t hx = head_ix;
  for (uint32_t i = 0; i < nn; i++) {
    V st[2 * NS];
    uint64_t ix = nw_ix[i];
    unpack(states + ix * (uint64_t)nw, st);
    head_ix = parent[ix];
    rlate = nw_ix + i + 1;
    rnlate = nn - 1 - i;
    vact = nact[i];
    uint64_t m = TL_MARK();
    int k = PHC(PH_INV, st, tl_spec.inv(st));
    if (k >= 0) { tstat[tid].nnew -= nn - 1 - i; violated_inv(k, (int64_t)parent[ix], st); }
    if (NMAX) max_eval(st, (int64_t)ix);
    TL_REL0(m);
  }
  head_ix = hx;
}

static void bflush_1(void) { bflush_nw(1); }
static void bflush_2(void) { bflush_nw(2); }
static void bflush_3(void) { bflush_nw(3); }
static void bflush_4(void) { bflush_nw(4); }
static void bflush_g(void) { bflush_nw(NW); }
static void (*bflush_fn)(void);
static inline void bflush(void) { bflush_fn(); }

static void eflush(int trunc) {
  if (!BATCH || !in_search || !bn || ocap) return;
  uint64_t hx = head_ix;
  if (trunc && !no_trunc) { trunc_ix = hx; trunc_act = tl_actseq; }
  bflush();
  trunc_ix = UINT64_MAX;
  head_ix = hx;
}

static void on_fail(void) { eflush(1); }

static void close_chunk(void) {
  for (uint64_t i = ch_cur; i < ch_end; i++) parent[i] = HOLE;
  ch_cur = ch_end = 0;
}

void tl_emit_init(V *s0) {
  tstat[tid].gen++;
  for (int i = 0; i < NS; i++) if (s0[i] == VNONE) tl_fail(256, "current state is not a legal state");
#ifdef TLAC_LAZY_FCN
  int sv_ii = tl_in_init;
  tl_in_init = 0;
  for (int i = 0; i < NS; i++) if ((!tl_spec.typed || !tl_spec.typed[i]) && (s0[i] & VT) && s0[i] != VOOT) s0[i] = tl_persist(s0[i]);
#endif
  int out = tl_spec.cons && !PHC(PH_CONS, s0, tl_spec.cons(s0));
  uint32_t w[NW];
  if (!pack_canon(s0, w, 0)) {
    if (init_replaying) longjmp(rjb, 1);
    outside(s0, 1, out);
  }
  int isnew = 1;
  int64_t ix = 0;
  if (!out) {
    if (tl_spec.view) {
      uint64_t vm = TL_MARK();
      V vw = tl_persist(v_norm(PHC(PH_VIEW, s0, tl_spec.view(s0))));
      TL_REL0(vm);
      ix = insert_view(w, vw, 0xFFFFFFFFu, &isnew);
    } else {
      ix = insert(w, 0xFFFFFFFFu, &isnew);
    }
  }
  if (!isnew) {
    if (init_replaying) {
      if (PHC(PH_INV, s0, tl_spec.inv(s0)) >= 0) longjmp(rjb, 1);
      if (PHC(PH_INITPROP, s0, tl_spec.initprop(s0)) >= 0) longjmp(rjb, 1);
    }
#ifdef TLAC_LAZY_FCN
    tl_in_init = sv_ii;
#endif
    return;
  }
  if (LIVE && !out) PHC(PH_LIVEINIT, s0, (live_init((uint64_t)ix, s0), 0));
  int k = PHC(PH_INV, s0, tl_spec.inv(s0));
  if (k >= 0) {
    if (init_replaying) longjmp(rjb, 1);
    tl_err_lock();
    printf("Error: Invariant %s is violated by the initial state:\n", tl_spec.invnames[k]);
    print_state(0, s0, 1);
    if (ofp && !odone) { fprintf(ofp, "V\t%d", k); oslots(s0); fputc('\n', ofp); }
    finish(12);
  }
  k = PHC(PH_INITPROP, s0, tl_spec.initprop(s0));
  if (k >= 0) {
    if (init_replaying) longjmp(rjb, 1);
    tl_err_lock();
    printf("Error: Property %s is violated by the initial state:\n", tl_spec.initnames[k]);
    print_state(0, s0, 1);
    if (ofp && !odone) { fprintf(ofp, "P\t%d", k); oslots(s0); fputc('\n', ofp); }
    finish(13);
  }
  if (init_replaying) {
#ifdef TLAC_LAZY_FCN
    tl_in_init = sv_ii;
#endif
    return;
  }
  if (NMAX && !out) max_eval(s0, ix);
#ifdef TLAC_DUMP_DOT
  if (dot_fp && isnew && !out) dot_emit_init((uint64_t)ix, w);
#endif
#ifdef TLAC_LAZY_FCN
  tl_in_init = sv_ii;
#endif
}

static void npush(uint64_t j) {
  if (nsn == nscap) { nscap = nscap ? 2 * nscap : 64; nsuc = realloc(nsuc, nscap * 4); if (!nsuc) { perror("realloc"); exit(75); } }
  nsuc[nsn++] = (uint32_t)j;
}

static inline int rflt_hit(const uint32_t *w, uint64_t h) {
  if (NW == 1) {
    uint32_t slot = (uint32_t)h & RFLT_M;
    uint64_t bit = 1ull << (slot & 63u);
    uint64_t *vp = &rflt_v[slot >> 6];
    uint32_t x = w[0];
    if ((*vp & bit) && rflt1[slot] == x) return 1;
    rflt1[slot] = x;
    *vp |= bit;
    return 0;
  }
  if (NW == 2) {
    uint32_t slot = (uint32_t)h & RFLT_M;
    uint64_t bit = 1ull << (slot & 63u);
    uint64_t *vp = &rflt_v[slot >> 6];
    uint64_t x;
    memcpy(&x, w, 8);
    if ((*vp & bit) && rflt2[slot] == x) return 1;
    rflt2[slot] = x;
    *vp |= bit;
    return 0;
  }
  uint32_t slot = (uint32_t)h & RFLT4_M;
  uint64_t bit = 1ull << (slot & 63u);
  uint64_t *vp = &rflt_v[slot >> 6];
  uint32_t *p = rflt4 + (size_t)slot * 4u;
  if (*vp & bit) {
    if (NW == 4) {
      uint64_t a0, a1, b0, b1;
      memcpy(&a0, p, 8); memcpy(&b0, w, 8);
      memcpy(&a1, p + 2, 8); memcpy(&b1, w + 2, 8);
      if (((a0 ^ b0) | (a1 ^ b1)) == 0) return 1;
    } else if (NW == 3) {
      uint64_t a0, b0;
      memcpy(&a0, p, 8); memcpy(&b0, w, 8);
      if (a0 == b0 && p[2] == w[2]) return 1;
    } else if (p[0] == w[0]) return 1;
  }
  memcpy(p, w, (size_t)NW * 4u);
  *vp |= bit;
  return 0;
}

static inline int cons_ph(V *s1) {
  int p = tl_phase;
  const V *sv = tl_phstate;
  tl_phase = PH_CONS;
  tl_phstate = s1;
  int r = tl_spec.cons(s1);
  tl_phase = p;
  tl_phstate = sv;
  return r;
}

static inline int acons_ph(V *s0, V *s1) {
  int p = tl_phase;
  const V *sv = tl_phstate;
  tl_phase = PH_ACONS;
  tl_phstate = s1;
  int r = tl_spec.acons(s0, s1);
  tl_phase = p;
  tl_phstate = sv;
  return r;
}

static __thread int emit_aid = -1;

static _Noreturn void unassigned_fail(V *s1) {
  tl_phase = PH_INCOMP; tl_phstate = s1;
  tl_fail(175, "successor state is not completely specified");
}

static inline void tl_emit_impl(V *s0, V *s1, int chk) {
  if (__builtin_expect(ocap, 0)) { if (ocap == 1) oemit(s1); else if (ocap == 3) replay_emit(s0, s1, chk); else if (ocap == 4) ap_emit(s1, chk); else disk_emit(s0, s1, chk); return; }
  TL_ENTER(0);
  tstat[tid].gen++;
  cur_succ++;
  if (chk) for (int i = 0; i < NS; i++) if (s1[i] == VNONE) { no_trunc = 1; unassigned_fail(s1); }
  if (tl_spec.cons) {
    uint64_t m = TL_MARK();
    no_trunc = 1;
    if (!cons_ph(s1) || !acons_ph(s0, s1)) {
      for (int i = 0; i < NS; i++) if (s1[i] == VOOT) outside(s1, 0, 1);
      int k = PHC(PH_INV, s1, tl_spec.inv(s1));
      if (k >= 0) { eflush(0); violated_inv(k, (int64_t)head_ix, s1); }
      k = PHC(PH_ACT, s1, tl_spec.act(s0, s1));
      if (k >= 0) { eflush(0); violated_act(k, (int64_t)head_ix, s1); }
      no_trunc = 0;
      TL_REL0(m);
      TL_LEAVE();
      return;
    }
    no_trunc = 0;
    TL_REL0(m);
  }
  V psb[NS], *ps;
  uint32_t w[NW];
#if defined(TLAC_STATS) || defined(TLAC_DUMP_DOT)
  int use_rflt = 0;
#else
  int use_rflt = NAMAX ? 0 : rflt_on;
#endif
  int pr = persist_and_pack(s1, psb, &ps, w, 1, use_rflt);
  if (!pr) outside(s1, 0, 0);
  if (pr < 0) goto dup;
  int64_t *amx_r = WGRAPH ? wg_rbuf + (size_t)tid * (size_t)NAMAX : NULL;
  if (__builtin_expect(NAMAX, 0)) amax_eval_vals(s0, ps, (int64_t)head_ix, 0, amx_r);
#ifdef TLAC_STATS
  if (!tl_spec.view) act_stats_record(tl_act_id, w, shash(w));
#endif
  int isnew;
  int64_t idx = 0;
  if (BATCH) {
    uint64_t h;
    if (NW == 1) {
      uint32_t x = w[0];
      h = mix64((uint64_t)x);
      if (!tl_spec.nsym && use_rflt && rflt_hit(w, h)) goto dup;
      bw[bn] = x;
    } else if (NW == 2) {
      uint64_t x;
      memcpy(&x, w, 8);
      h = mix64(x);
      if (!tl_spec.nsym && use_rflt && rflt_hit(w, h)) goto dup;
      memcpy(bw + (size_t)bn * 2, &x, 8);
    } else if (NW == 4) {
      uint64_t x0, x1;
      memcpy(&x0, w, 8);
      memcpy(&x1, w + 2, 8);
      h = shash128(x0, x1);
      if (!tl_spec.nsym && use_rflt && rflt_hit(w, h)) goto dup;
      memcpy(bw + (size_t)bn * 4, &x0, 8);
      memcpy(bw + (size_t)bn * 4 + 2, &x1, 8);
    } else if (NW == 3) {
      uint64_t x0;
      memcpy(&x0, w, 8);
      h = shash128(x0, w[2]);
      if (!tl_spec.nsym && use_rflt && rflt_hit(w, h)) goto dup;
      memcpy(bw + (size_t)bn * 3, &x0, 8);
      bw[(size_t)bn * 3 + 2] = w[2];
    } else {
      if (NW) memcpy(bw + (size_t)bn * NW, w, (size_t)NW * 4);
      h = shash(w);
    }
    bpr[bn] = (uint32_t)head_ix;
    bact[bn] = tl_actseq;
    bh[bn++] = h;
    if (bn == BK) {
      uint64_t hx = head_ix;
      bflush();
      head_ix = hx;
    }
  dup:
    if (tl_spec.nact) {
      uint64_t m = TL_MARK();
      no_trunc = 1;
      int k = PHC(PH_ACT, s1, tl_spec.act(s0, s1));
      no_trunc = 0;
      if (k >= 0) {
        eflush(0);
        violated_act(k, (int64_t)head_ix, s1);
      }
      TL_REL0(m);
    }
    TL_LEAVE();
    return;
  }
  if (tl_spec.view) {
    uint64_t vm = TL_MARK();
    V vw = tl_persist(v_norm(PHC(PH_VIEW, ps, tl_spec.view(ps))));
    TL_REL0(vm);
    idx = insert_view(w, vw, (uint32_t)head_ix, &isnew);
#ifdef TLAC_STATS
    act_stats_record(tl_act_id, states + (uint64_t)idx * NW, shash(states + (uint64_t)idx * NW));
#endif
  } else {
    idx = insert(w, (uint32_t)head_ix, &isnew);
  }
  uint64_t m = TL_MARK();
#ifdef TLAC_DUMP_DOT
  if (dot_fp) dot_emit_edge(head_ix, (uint64_t)idx, isnew, w, tl_act_id);
#endif
  if (isnew && tl_spec.ninv) {
    rnlate = 0;
    int k = PHC(PH_INV, ps, tl_spec.inv(ps));
    if (k >= 0) violated_inv(k, (int64_t)head_ix, ps);
  }
  if (isnew && NMAX) max_eval(ps, idx);
  if (tl_spec.nact) {
    int k = PHC(PH_ACT, s1, tl_spec.act(s0, s1));
    if (k >= 0) violated_act(k, (int64_t)head_ix, s1);
  }
  if (LIVE && (uint64_t)idx != head_ix) {
    elog_t *l = &elogs[tid];
    elog_need(l, (uint64_t)ES);
    uint32_t *e = l->p + l->n;
    e[0] = (uint32_t)idx;
    for (int w = 1; w < ES; w++) e[w] = 0;
    l->n += (uint64_t)ES;
    l->p[cur_rec]++;
  }
  if (LIVE && isnew) npush((uint64_t)idx);
  if (__builtin_expect(WGRAPH, 0)) wgraph_record((uint32_t)head_ix, (uint32_t)idx, cur_act_id(), amx_r);
  TL_REL0(m);
  TL_LEAVE();
}

void tl_emit(V *s0, V *s1) {
  tl_emit_impl(s0, s1, 1);
}

void tl_emit_full(V *s0, V *s1) {
  tl_emit_impl(s0, s1, 0);
}

void tl_emit_a(V *s0, V *s1, int a) {
  emit_aid = a;
  tl_emit_impl(s0, s1, 1);
  emit_aid = -1;
}

static inline void sset_w(uint64_t v, int w, uint64_t m) {
  if (m) atomic_fetch_or_explicit((_Atomic uint64_t *)&sbits[v * (uint64_t)SW + (uint64_t)w], m, memory_order_relaxed);
}

#define LEV(e) ({ uint64_t m_ = TL_MARK(); int r_ = (e); TL_REL0(m_); r_; })

static void live_init(uint64_t ix, V *s) {
  const tl_glive *G = tl_spec.glive;
  if (G->nci) {
    uint64_t loc[SW];
    memset(loc, 0, sizeof loc);
    for (int c = 0; c < G->nci; c++) if (LEV(G->sp[c](s))) loc[c >> 6] |= 1ull << (c & 63);
    for (int w = 0; w < SW; w++) sset_w(ix, w, loc[w]);
  }
  if (G->nc > G->nci) atomic_fetch_or_explicit(&ipend[ix >> 6], 1ull << (ix & 63), memory_order_relaxed);
}

static inline int claim(uint64_t j) {
  if (j >= ninit) return 0;
  uint64_t b = 1ull << (j & 63);
  return (atomic_fetch_and_explicit(&ipend[j >> 6], ~b, memory_order_relaxed) & b) != 0;
}

static void live_after(uint64_t i, V *s0) {
  const tl_glive *G = tl_spec.glive;
  const uint32_t *rec = elogs[tid].p + cur_rec;
  uint32_t n = rec[0];
  V sv[2 * NS];
  tl_phase = PH_LIVE;
  if (G->nc > G->nci) {
    if (claim(i)) npush(i);
    for (uint32_t x = 0; x < n; x++) if (claim(rec[1 + (uint64_t)x * ES])) npush(rec[1 + (uint64_t)x * ES]);
  }
  uint64_t loc[SW];
  if (nsn && G->nc) for (uint64_t k = 0; k < nsn; k++) {
    uint32_t j = nsuc[k];
    unpack(states + (uint64_t)j * NW, sv);
    memset(loc, 0, sizeof loc);
    for (int c = j < ninit ? G->nci : 0; c < G->nc; c++) if (LEV(G->sp[c](sv))) loc[c >> 6] |= 1ull << (c & 63);
    for (int w = 0; w < SW; w++) sset_w(j, w, loc[w]);
  }
  nsn = 0;
  memset(loc, 0, sizeof loc);
  for (int c = G->nc; c < GSP; c++) if (LEV(G->sp[c](s0))) loc[c >> 6] |= 1ull << (c & 63);
  if (G->nstut) for (int a = 0; a < GAP; a++) if (G->ap_kind[a] == 0 && LEV(G->ap[a](s0, s0))) {
    int b = GSP + G->ap_stut[a]; loc[b >> 6] |= 1ull << (b & 63);
  }
  for (int w = 0; w < SW; w++) sset_w(i, w, loc[w]);
  if (GAP && n) {
    const uint64_t *sb = sbits + i * (uint64_t)SW;
    int act[GAP], nact = 0;
    for (int a = 0; a < GAP; a++) {
      unsigned char k = G->ap_kind[a];
      if (!k || ((sb[G->ap_en[a] >> 6] >> (G->ap_en[a] & 63)) & 1u)) act[nact++] = a;
    }
    if (nact) for (uint32_t x = 0; x < n; x++) {
      uint32_t *e = (uint32_t *)rec + 1 + (uint64_t)x * ES;
      unpack(states + (uint64_t)e[0] * NW, sv);
      for (int k = 0; k < nact; k++) { int a = act[k]; if (LEV(G->ap[a](s0, sv))) e[1 + (a >> 5)] |= 1u << (a & 31); }
    }
  }
  tl_phase = PH_NONE;
}

static void expand(uint64_t i, const uint32_t *st) {
  V cur[2 * NS], s1[2 * NS];
  head_ix = i;
  tl_transient_begin();
  unpack(st, cur);
  memset(s1, 0xFF, (size_t)(2 * NS) * sizeof(V));
  cur_succ = 0;
  if (LIVE) {
    elog_t *l = &elogs[tid];
    elog_need(l, 1);
    cur_rec = l->n;
    l->p[l->n++] = 0;
    eix[i] = ((uint64_t)tid << 48) | cur_rec;
  }
#ifdef TLAC_STATS
  act_stats_begin();
#elif defined(TLAC_DUMP_DOT)
  tl_act_id = -1;
#endif
  tl_aid = -1;
  tl_phase = PH_NEXT;
  tl_spec.next(cur, s1);
  tl_phase = PH_NONE;
  tl_aid = -1;
#ifdef TLAC_STATS
  act_stats_end(tid, cur);
#endif
  if (cur_succ == 0 && tl_spec.deadlock) {
    if (ocap == 2 && !dimm) { ddead(); return; }
    eflush(0);
    tl_err_lock();
    printf("Error: Deadlock reached.\n");
    printf("Error: The behavior up to this point is:\n");
    print_trace((int64_t)i, NULL);
    if (ofp && !odone) { fputc('D', ofp); opacked(st); fputc('\n', ofp); }
    finish(11);
  }
  if (LIVE) live_after(i, cur);
}

static __thread char *stk_lo;

static void oracle_abort(void) {
  if (!ofp || odone) return;
  odone = 1;
  fflush(ofp);
  close(fileno(ofp));
  int st;
  while (waitpid(opid, &st, 0) < 0 && errno == EINTR) {}
}

static void on_segv(int sig, siginfo_t *si, void *uc) {
  (void)uc;
  char *a = si->si_addr;
  if (!stk_lo || a < stk_lo - (64 << 20) || a >= stk_lo + 65536) { signal(sig, SIG_DFL); return; }
  dseg_event();
  if (so_armed) siglongjmp(so_jb, 1);
  _exit(75);
}

static void stack_guard(void) {
  pthread_attr_t at;
  void *a;
  size_t n;
  if (pthread_getattr_np(pthread_self(), &at) == 0) {
    if (pthread_attr_getstack(&at, &a, &n) == 0) stk_lo = a;
    pthread_attr_destroy(&at);
  }
  stack_t ss = {.ss_sp = mmap(NULL, 1 << 16, PROT_READ | PROT_WRITE, MAP_PRIVATE | MAP_ANONYMOUS, -1, 0), .ss_size = 1 << 16, .ss_flags = 0};
  if (ss.ss_sp != MAP_FAILED) sigaltstack(&ss, NULL);
}

static void *worker(void *arg) {
  tid = (int)(intptr_t)arg;
  if (tid) stack_guard();
  tl_thread_init();
  tl_flush_hook = on_fail;
#ifdef TLAC_DUMP_DOT
  dot_thread_open();
#endif
  in_search = 1;
  if (sigsetjmp(so_jb, 1)) { so_armed = 0; tl_fail_so(); }
  so_armed = 1;
  if (BATCH) {
    bw = malloc((size_t)BK * (size_t)(NW ? NW : 1) * 4);
    bpr = malloc(BK * 4);
    bact = malloc(BK * 4);
    bh = malloc(BK * 8);
    if (!bw || !bpr || !bact || !bh) { perror("malloc"); exit(75); }
#ifdef TLAC_NOFAST
    if (0) {
#else
    if (tl_spec.nsym || ALL_TYPED) {
#endif
      if (NW == 1) { rflt1 = malloc(RFLT_N * 4); if (!rflt1) { perror("malloc"); exit(75); } rflt_on = 1; }
      else if (NW == 2) { rflt2 = malloc(RFLT_N * 8); if (!rflt2) { perror("malloc"); exit(75); } rflt_on = 1; }
      else if (NW >= 1 && NW <= 4) { rflt4 = malloc(RFLT4_N * 16); if (!rflt4) { perror("malloc"); exit(75); } rflt_on = 1; }
    }
  }
  for (;;) {
    uint64_t ch = lvl_chunk;
    for (;;) {
      uint64_t c = atomic_fetch_add_explicit(&next_ix, ch, memory_order_relaxed);
      if (c >= lvl_hi) break;
      tl_qs();
      if (atomic_load_explicit(&halt, memory_order_relaxed)) { tl_offline(); for (;;) pause(); }
      uint64_t e = c + ch < lvl_hi ? c + ch : lvl_hi;
      for (uint64_t i = c; i < e; i++) if (parent[i] != HOLE) expand(i, states + i * NW);
      if (tid == 0) {
        if (term) { printf("Terminated.\n"); finish(143); }
        double t = elapsed();
        if (t - last_progress >= 60) {
          last_progress = t;
          printf("Progress: ");
          stats_line();
          fflush(stdout);
        }
      }
    }
    {
      if (bn) { tl_transient_begin(); bflush(); }
      close_chunk();
      tl_offline();
      int r = pthread_barrier_wait(&bar);
      if (r == PTHREAD_BARRIER_SERIAL_THREAD) {
        lvl_lo = lvl_hi;
        lvl_hi = atomic_load(&nalloc);
        lvl_chunk = calc_chunk(lvl_hi - lvl_lo);
        atomic_store(&next_ix, lvl_lo);
        done = lvl_lo == lvl_hi;
      }
      pthread_barrier_wait(&bar);
      if (done) break;
    }
  }
#ifdef TLAC_DUMP_DOT
  dot_thread_flush(0);
#endif
  return NULL;
}


static void on_term(int sig) { (void)sig; if (bfsdone) _exit(143); term = 1; }

typedef struct { uint32_t v, low; uint64_t pos; } gframe_t;
typedef struct { uint32_t s, n, tg; } gseg_t;
typedef struct { uint32_t *p; uint64_t n, cap; } u32v_t;

static inline void u32v_push(u32v_t *q, uint32_t x) {
  if (q->n == q->cap) {
    q->cap = q->cap ? q->cap * 2 : 1024;
    q->p = realloc(q->p, q->cap * 4);
    if (!q->p) { perror("realloc"); exit(75); }
  }
  q->p[q->n++] = x;
}

static inline int gabit(uint32_t s, const uint32_t *ed, int a) {
  const tl_glive *G = tl_spec.glive;
  unsigned char k = G->ap_kind[a];
  if (k == 1) return !sbit(s, G->ap_en[a]) || (ed ? (int)((ed[1 + (a >> 5)] >> (a & 31)) & 1u) : 0);
  return ed ? (int)((ed[1 + (a >> 5)] >> (a & 31)) & 1u) : sbit(s, GSP + G->ap_stut[a]);
}

static inline int eaa_ok(uint32_t s, const uint32_t *ed, const int *eaa) {
  for (int i = 0; i < eaa[0]; i++) if (!gabit(s, ed, eaa[1 + i])) return 0;
  return 1;
}

static inline int eas_ok(uint32_t s, const uint64_t *m) {
  const uint64_t *sb = sbits + (uint64_t)s * (uint64_t)SW;
  for (int w = 0; w < SW; w++) if ((sb[w] & m[w]) != m[w]) return 0;
  return 1;
}

typedef struct {
  uint64_t N;
  int tab, nt, ni, np, K;
  const int *cons, *ful, *tmap, *tloc;
  const int *const *nx;
  const int *const *acc_nx;
  const uint8_t *t_self;
  const uint32_t *id, *gst, *gtn, *gcomp;
  const int *aes, *aea, *eaa, *sf;
  uint32_t nn;
} gctx_t;

static inline uint32_t gc_s(const gctx_t *C, uint32_t v) { return C->K == 1 ? v : C->gst[v]; }
static inline int gc_lt(const gctx_t *C, uint32_t v) { return C->K == 1 ? 0 : (int)C->gtn[v]; }
static inline int gc_t(const gctx_t *C, uint32_t v) { return C->K == 1 ? C->tmap[0] : C->tmap[C->gtn[v]]; }
static inline uint32_t gc_id(const gctx_t *C, uint32_t s, int lt) { return C->K == 1 ? s : C->id[(uint64_t)s * (uint64_t)C->K + (uint64_t)lt]; }
static inline int gc_deg(const gctx_t *C, int lt) { return C->K == 1 ? 1 : C->acc_nx[lt][0]; }
static inline int gc_nx(const gctx_t *C, int lt, int ki) { return C->K == 1 ? 0 : C->acc_nx[lt][1 + ki]; }
static inline int gc_self(const gctx_t *C, int lt) { return C->K == 1 ? 1 : C->t_self[lt]; }

static uint32_t gnode_mask(const gctx_t *C, uint32_t v, int np_eff) {
  uint32_t m = 0, s = gc_s(C, v);
  int b = 0;
  for (int i = 0; i < C->aes[0]; i++, b++) if (sbit(s, C->aes[1 + i])) m |= 1u << b;
  if (np_eff) {
    int t = gc_t(C, v);
    for (int p = 0; p < np_eff; p++, b++) if (C->ful[(uint64_t)t * (uint64_t)C->np + (uint64_t)p]) m |= 1u << b;
  }
  return m;
}

static uint32_t gedge_mask(const gctx_t *C, uint32_t s, const uint32_t *ed, int base) {
  uint32_t m = 0;
  for (int i = 0; i < C->aea[0]; i++) if (gabit(s, ed, C->aea[1 + i])) m |= 1u << (base + i);
  return m;
}

static uint64_t gcycle(const gctx_t *C, uint32_t ev, uint32_t cid, const uint32_t *scc, uint32_t kn, const uint32_t *cidx, uint32_t **out_cyc) {
  int np_eff = C->K > 1 ? C->np : 0, base = C->aes[0] + np_eff, R = base + C->aea[0];
  if (R > 20 || ((uint64_t)kn << R) > (1u << 22)) return 0;
  uint32_t M = 1u << R, full = M - 1u, m0 = gnode_mask(C, ev, np_eff);
  if (gc_self(C, gc_lt(C, ev)) && (!C->eaa[0] || eaa_ok(gc_s(C, ev), NULL, C->eaa)) && (m0 | gedge_mask(C, gc_s(C, ev), NULL, base)) == full) {
    uint32_t *cyc = malloc(4); cyc[0] = ev; *out_cyc = cyc; return 1;
  }
  uint64_t S = (uint64_t)kn * (uint64_t)M;
  uint32_t *par = malloc(S * 4), *dist = malloc(S * 4), s0 = cidx[ev] * M + m0, goal_prev = NONE, goal_d = NONE, d = 0;
  memset(par, 0xFF, S * 4); memset(dist, 0xFF, S * 4);
  u32v_t q0 = {0}, q1 = {0};
  par[s0] = s0; dist[s0] = 0; u32v_push(&q0, s0);
  while (q0.n) {
    for (uint64_t h = 0; h < q0.n; h++) {
      uint32_t c = q0.p[h];
      if (dist[c] != d) continue;
      uint32_t v = scc[c / M], m = c % M, s = gc_s(C, v);
      int lt = gc_lt(C, v), deg = gc_deg(C, lt);
      const uint32_t *rec = adj(s);
      int64_t lim = goal_d != NONE ? 0 : (int64_t)rec[0];
      for (int64_t x = -1; x < lim; x++) {
        const uint32_t *ed = x < 0 ? NULL : rec + 1 + (uint64_t)x * ES;
        if (C->eaa[0] && !eaa_ok(s, ed, C->eaa)) continue;
        uint32_t s1 = x < 0 ? s : ed[0], em = gedge_mask(C, s, ed, base), nd = d + (uint32_t)(x >= 0);
        for (int ki = 0; ki < deg; ki++) {
          uint32_t w = gc_id(C, s1, gc_nx(C, lt, ki));
          if (w == NONE || C->gcomp[w] != cid) continue;
          uint32_t m2 = m | em | gnode_mask(C, w, np_eff);
          if (w == ev && m2 == full) { goal_prev = c; goal_d = nd; if (x < 0) goto done_bfs; break; }
          uint32_t nc_ = cidx[w] * M + m2;
          if (dist[nc_] > nd) { dist[nc_] = nd; par[nc_] = c; u32v_push(x < 0 ? &q0 : &q1, nc_); }
        }
      }
    }
    if (goal_d != NONE) break;
    u32v_t tmp = q0; q0 = q1; q1 = tmp; q1.n = 0; d++;
  }
done_bfs:;
  uint64_t nc = 0;
  if (goal_prev != NONE) {
    for (uint32_t c = goal_prev; c != s0; c = par[c]) nc++;
    nc += 2;
    uint32_t *cyc = malloc(nc * 4);
    uint64_t p = nc - 1;
    cyc[p] = ev;
    for (uint32_t c = goal_prev; c != s0; c = par[c]) cyc[--p] = scc[c / M];
    cyc[0] = ev; *out_cyc = cyc;
  }
  free(q0.p); free(q1.p); free(par); free(dist);
  return nc;
}

static uint32_t gpath_greedy(const gctx_t *C, uint32_t from, int kind, int idx_, uint32_t cid, uint32_t *mark, uint32_t *mstamp, uint32_t *bpar, uint32_t *bq, u32v_t *cyc) {
  uint32_t st = ++(*mstamp);
  uint64_t h = 0, t = 0;
  bq[t++] = from; mark[from] = st;
  while (h < t) {
    uint32_t v = bq[h++], s = gc_s(C, v), step = NONE;
    int lt = gc_lt(C, v), deg = gc_deg(C, lt), hit = 0;
    const uint32_t *rec = adj(s);
    if (kind == 0) hit = sbit(s, idx_);
    else if (kind == 1) hit = C->ful[(uint64_t)gc_t(C, v) * (uint64_t)C->np + (uint64_t)idx_];
    else if (kind == 2) hit = v == (uint32_t)idx_;
    else for (int64_t x = -1; x < (int64_t)rec[0] && !hit; x++) {
      const uint32_t *ed = x < 0 ? NULL : rec + 1 + (uint64_t)x * ES;
      if ((C->eaa[0] && !eaa_ok(s, ed, C->eaa)) || (kind == 3 && !gabit(s, ed, idx_))) continue;
      for (int ki = 0; ki < deg && !hit; ki++) {
        uint32_t w = gc_id(C, x < 0 ? s : ed[0], gc_nx(C, lt, ki));
        if (w != NONE && C->gcomp[w] == cid) {
          hit = 1;
          step = w;
        }
      }
    }
    if (hit) {
      uint64_t k = 0;
      for (uint32_t x = v; x != from; x = bpar[x]) k++;
      uint64_t j = cyc->n + k;
      for (uint64_t i = 0; i < k; i++) u32v_push(cyc, 0);
      for (uint32_t x = v; x != from; x = bpar[x]) cyc->p[--j] = x;
      if (step != NONE) { u32v_push(cyc, step); return step; }
      return v;
    }
    for (int64_t x = -1; x < (int64_t)rec[0]; x++) {
      const uint32_t *ed = x < 0 ? NULL : rec + 1 + (uint64_t)x * ES;
      if (C->eaa[0] && !eaa_ok(s, ed, C->eaa)) continue;
      for (int ki = 0; ki < deg; ki++) {
        uint32_t w = gc_id(C, x < 0 ? s : ed[0], gc_nx(C, lt, ki));
        if (w != NONE && C->gcomp[w] == cid && mark[w] != st) { mark[w] = st; bpar[w] = v; bq[t++] = w; }
      }
    }
  }
  tl_fail(75 | TL_LOCAL, "liveness: no path inside a strongly connected component");
}

static uint64_t gcycle_greedy(const gctx_t *C, uint32_t ev, uint32_t cid, uint32_t **out_cyc) {
  uint32_t *mark = calloc((size_t)C->nn + 1, 4), *bpar = malloc(((size_t)C->nn + 1) * 4), *bq = malloc(((size_t)C->nn + 1) * 4), mstamp = 0, cur = ev;
  u32v_t cyc = {0};
  u32v_push(&cyc, ev);
  for (int i = 0; i < C->aes[0]; i++) {
    int ok = 0;
    for (uint64_t k = 0; k < cyc.n && !ok; k++) ok = sbit(gc_s(C, cyc.p[k]), C->aes[1 + i]);
    if (!ok) cur = gpath_greedy(C, cur, 0, C->aes[1 + i], cid, mark, &mstamp, bpar, bq, &cyc);
  }
  if (C->K > 1) for (int p = 0; p < C->np; p++) {
    int ok = 0;
    for (uint64_t k = 0; k < cyc.n && !ok; k++) ok = C->ful[(uint64_t)gc_t(C, cyc.p[k]) * (uint64_t)C->np + (uint64_t)p];
    if (!ok) cur = gpath_greedy(C, cur, 1, p, cid, mark, &mstamp, bpar, bq, &cyc);
  }
  for (int i = 0; i < C->aea[0]; i++) {
    int a = C->aea[1 + i], ok = 0;
    for (uint64_t k = 0; k + 1 < cyc.n && !ok; k++) {
      uint32_t s0 = gc_s(C, cyc.p[k]), s1 = gc_s(C, cyc.p[k + 1]);
      if (s0 == s1) ok = (!C->eaa[0] || eaa_ok(s0, NULL, C->eaa)) && gabit(s0, NULL, a);
      else {
        for (uint32_t x = 0, n = adj(s0)[0]; x < n && !ok; x++) {
          const uint32_t *ed = adj(s0) + 1 + (uint64_t)x * ES;
          ok = ed[0] == s1 && (!C->eaa[0] || eaa_ok(s0, ed, C->eaa)) && gabit(s0, ed, a);
        }
      }
    }
    if (!ok) cur = gpath_greedy(C, cur, 3, a, cid, mark, &mstamp, bpar, bq, &cyc);
  }
  if (cur == ev && cyc.n == 1) cur = gpath_greedy(C, cur, 4, 0, cid, mark, &mstamp, bpar, bq, &cyc);
  if (cur != ev) gpath_greedy(C, cur, 2, (int)ev, cid, mark, &mstamp, bpar, bq, &cyc);
  free(mark); free(bpar); free(bq);
  *out_cyc = cyc.p;
  return cyc.n;
}

static uint64_t cyc_print_len(const gctx_t *C, uint32_t ev, const uint32_t *cyc, uint64_t nc) {
  uint32_t es = gc_s(C, ev), last = es;
  uint64_t ce = nc ? nc - 1 : 0, cnt = 0;
  while (ce > 1 && gc_s(C, cyc[ce - 1]) == es) ce--;
  for (uint64_t i = 1; i < ce; i++) { uint32_t s = gc_s(C, cyc[i]); if (s != last) { last = s; cnt++; } }
  return cnt;
}

static _Noreturn void glasso_emit(const gctx_t *C, const uint8_t *acc_bits) {
  u32v_t ents = {0};
  uint32_t *ppar = NULL;
  if (!C->tab) {
    uint32_t *dep = malloc(C->N * 4), dmin = NONE;
    for (uint64_t s = 0; s < C->N; s++) {
      dep[s] = parent[s] == NONE ? 0 : parent[s] == HOLE ? NONE : dep[parent[s]] + 1;
      uint32_t c = C->gcomp[s];
      if (c != NONE && (acc_bits[c >> 3] >> (c & 7) & 1u) && dep[s] < dmin) dmin = dep[s];
    }
    for (uint64_t s = 0; s < C->N; s++) {
      uint32_t c = C->gcomp[s];
      if (c != NONE && (acc_bits[c >> 3] >> (c & 7) & 1u) && dep[s] == dmin) u32v_push(&ents, (uint32_t)s);
    }
    free(dep);
  } else {
    uint64_t M = C->N * (uint64_t)C->nt;
    if (M >= NONE) tl_fail(75 | TL_LOCAL, "liveness: behaviour graph too large");
    uint32_t *dist = malloc(M * 4), d = 0;
    ppar = malloc(M * 4);
    memset(dist, 0xFF, M * 4); memset(ppar, 0xFF, M * 4);
    u32v_t q0 = {0}, q1 = {0};
    for (uint64_t s = 0; s < ninit; s++) for (int t = 0; t < C->ni; t++) if (C->cons[t] < 0 || sbit(s, C->cons[t])) {
      uint32_t u = (uint32_t)(s * (uint64_t)C->nt + (uint64_t)t);
      dist[u] = 0; ppar[u] = NONE; u32v_push(&q0, u);
    }
    while (q0.n) {
      for (uint64_t h = 0; h < q0.n; h++) {
        uint32_t u = q0.p[h];
        if (dist[u] != d) continue;
        uint32_t s = u / (uint32_t)C->nt;
        int t = (int)(u % (uint32_t)C->nt), lt = C->tloc[t];
        if (lt >= 0) {
          uint32_t v = gc_id(C, s, lt);
          if (v != NONE && C->gcomp[v] != NONE && (acc_bits[C->gcomp[v] >> 3] >> (C->gcomp[v] & 7) & 1u)) u32v_push(&ents, u);
        }
        const int *ntx = C->nx[t];
        const uint32_t *rec = adj(s);
        int64_t lim = ents.n ? 0 : (int64_t)rec[0];
        for (int64_t x = -1; x < lim; x++) {
          uint32_t s1 = x < 0 ? s : rec[1 + (uint64_t)x * ES], nd = d + (uint32_t)(x >= 0);
          for (int k = 0; k < ntx[0]; k++) {
            int t1 = ntx[1 + k];
            if (C->cons[t1] >= 0 && !sbit(s1, C->cons[t1])) continue;
            uint32_t w = s1 * (uint32_t)C->nt + (uint32_t)t1;
            if (dist[w] > nd) { dist[w] = nd; ppar[w] = u; u32v_push(x < 0 ? &q0 : &q1, w); }
          }
        }
      }
      if (ents.n) break;
      u32v_t tmp = q0; q0 = q1; q1 = tmp; q1.n = 0; d++;
    }
    free(q0.p); free(q1.p); free(dist);
  }
  uint32_t *scc = malloc(((size_t)C->nn + 1) * 4), *cidx = malloc(((size_t)C->nn + 1) * 4);
  int *eff_aea = C->sf && C->sf[0] > 0 ? malloc(((size_t)C->aea[0] + (size_t)C->sf[0] + 1) * sizeof(int)) : NULL;
  gctx_t C2 = *C;
  uint32_t best_u = ents.p[0], best_ev = 0, last_cid = NONE, *best_cyc = NULL;
  uint64_t best_nc = 0, best_len = UINT64_MAX, kn = 0, lim = ents.n < 32 ? ents.n : 32;
  for (uint64_t ei = 0; ei < lim; ei++) {
    uint32_t u = ents.p[ei], ev = !C->tab ? u : gc_id(C, u / (uint32_t)C->nt, C->tloc[u % (uint32_t)C->nt]), cid = C->gcomp[ev];
    if (cid != last_cid) {
      kn = 0;
      for (uint32_t v = 0; v < C->nn; v++) if (C->gcomp[v] == cid) { cidx[v] = (uint32_t)kn; scc[kn++] = v; }
      last_cid = cid;
      if (eff_aea) {
        uint64_t all_e[SW ? SW : 1];
        memset(all_e, 0xFF, sizeof all_e);
        for (uint64_t k = 0; k < kn; k++) {
          const uint64_t *sb = sbits + (uint64_t)gc_s(C, scc[k]) * (uint64_t)SW;
          for (int sw = 0; sw < SW; sw++) all_e[sw] &= sb[sw];
        }
        int na = C->aea[0];
        for (int i = 0; i < na; i++) eff_aea[1 + i] = C->aea[1 + i];
        for (int f = 0; f < C->sf[0]; f++) {
          int e = C->sf[1 + 2 * f], a = C->sf[2 + 2 * f];
          if ((all_e[e >> 6] >> (e & 63)) & 1u) continue;
          int dup = 0;
          for (int i = 0; i < na && !dup; i++) dup = eff_aea[1 + i] == a;
          if (!dup) eff_aea[1 + na++] = a;
        }
        eff_aea[0] = na;
        C2.aea = eff_aea;
      }
    }
    uint32_t *cyc = NULL;
    uint64_t nc = gcycle(&C2, ev, cid, scc, (uint32_t)kn, cidx, &cyc);
    if (!nc) {
      if (best_cyc) continue;
      nc = gcycle_greedy(&C2, ev, cid, &cyc);
      best_u = u;
      best_ev = ev;
      best_cyc = cyc;
      best_nc = nc;
      break;
    }
    uint64_t pl = cyc_print_len(&C2, ev, cyc, nc);
    if (pl < best_len) {
      free(best_cyc);
      best_u = u;
      best_ev = ev;
      best_cyc = cyc;
      best_nc = nc;
      best_len = pl;
      if (pl == 0) break;
    } else {
      free(cyc);
    }
  }
  uint64_t npre = 0;
  for (uint32_t x = best_u; x != NONE; x = C->tab ? ppar[x] : parent[x]) npre++;
  uint32_t *pre = malloc(npre * 4);
  uint64_t j = npre;
  for (uint32_t x = best_u; x != NONE; x = C->tab ? ppar[x] : parent[x]) pre[--j] = C->tab ? x / (uint32_t)C->nt : x;
  tl_err_lock();
  printf("Error: Temporal properties were violated.\n\nError: The following behavior constitutes a counter-example:\n\n");
  int n = 1;
  uint32_t last = NONE, es = gc_s(C, best_ev);
  for (uint64_t i = 0; i < npre; i++) {
    if (pre[i] != last) {
      last = pre[i];
      print_packed(n, states + (uint64_t)last * NW, n == 1);
      n++;
    }
  }
  int np0 = n - 1;
  uint64_t ce = best_nc ? best_nc - 1 : 0;
  while (ce > 1 && gc_s(C, best_cyc[ce - 1]) == es) ce--;
  for (uint64_t i = 1; i < ce; i++) {
    uint32_t s = gc_s(C, best_cyc[i]);
    if (s != last) {
      last = s;
      print_packed(n, states + (uint64_t)last * NW, 0);
      n++;
    }
  }
  if (n == np0 + 1) printf("State %d: Stuttering\n\n", n);
  else printf("Back to state %d\n\n", np0);
  finish(13);
}

static int gscc_ok(const gctx_t *C, uint32_t cid, const uint32_t *cm, uint32_t kn,
                   const uint64_t *aes_m, const uint64_t *wf_en_m, const uint32_t *req_a, int all_wf) {
  const tl_glive *G = tl_spec.glive;
  int has_aes = C->aes[0] > 0, has_aea = C->aea[0] > 0, has_eaa = C->eaa[0] > 0, EW = ES - 1;
  if (kn == 1) {
    uint32_t v = cm[0], s = gc_s(C, v);
    if (!gc_self(C, gc_lt(C, v)) || (has_eaa && !eaa_ok(s, NULL, C->eaa))) return 0;
    if (C->K > 1) for (int p = 0; p < C->np; p++) if (!C->ful[(uint64_t)gc_t(C, v) * (uint64_t)C->np + (uint64_t)p]) return 0;
    if (has_aes && !eas_ok(s, aes_m)) return 0;
    if (has_aea) {
      if (all_wf) {
        const uint64_t *sb = sbits + (uint64_t)s * (uint64_t)SW;
        for (int sw = 0; sw < SW; sw++) if (sb[sw] & wf_en_m[sw]) return 0;
      } else for (int i = 0; i < C->aea[0]; i++) if (!gabit(s, NULL, C->aea[1 + i])) return 0;
    }
    return 1;
  }
  if (C->K > 1) for (int p = 0; p < C->np; p++) {
    int f = 0;
    for (uint32_t k = 0; k < kn && !f; k++) f = C->ful[(uint64_t)gc_t(C, cm[k]) * (uint64_t)C->np + (uint64_t)p];
    if (!f) return 0;
  }
  if (!has_aes && !has_aea) return 1;
  uint64_t got_s[SW ? SW : 1], all_en[SW ? SW : 1], stut_s[SW ? SW : 1];
  if (has_aes) memset(got_s, 0, sizeof got_s);
  if (has_aea) { memset(all_en, 0xFF, sizeof all_en); if (!all_wf) memset(stut_s, 0, sizeof stut_s); }
  for (uint32_t k = 0; k < kn; k++) {
    uint32_t u = cm[k], su = gc_s(C, u);
    const uint64_t *sb = sbits + (uint64_t)su * (uint64_t)SW;
    if (has_aes) for (int sw = 0; sw < SW; sw++) got_s[sw] |= sb[sw];
    if (has_aea) {
      for (int sw = 0; sw < SW; sw++) all_en[sw] &= sb[sw];
      if (!all_wf && (!has_eaa || eaa_ok(su, NULL, C->eaa))) {
        int ltu = gc_lt(C, u), has_st = C->K == 1;
        for (int ki = 0; !has_st && ki < gc_deg(C, ltu); ki++) {
          uint32_t wu = gc_id(C, su, gc_nx(C, ltu, ki));
          has_st = wu != NONE && C->gcomp[wu] == cid;
        }
        if (has_st) for (int sw = 0; sw < SW; sw++) stut_s[sw] |= sb[sw];
      }
    }
  }
  if (has_aes) for (int sw = 0; sw < SW; sw++) if ((got_s[sw] & aes_m[sw]) != aes_m[sw]) return 0;
  if (!has_aea) return 1;
  uint32_t got_a[EW ? EW : 1];
  memset(got_a, 0, sizeof got_a);
  for (int i = 0; i < C->aea[0]; i++) {
    int a = C->aea[1 + i];
    if (G->ap_kind[a] == 1) { int e = G->ap_en[a]; if (!((all_en[e >> 6] >> (e & 63)) & 1u)) got_a[a >> 5] |= 1u << (a & 31); }
    else if (G->ap_kind[a] == 0) { int st = GSP + G->ap_stut[a]; if ((stut_s[st >> 6] >> (st & 63)) & 1u) got_a[a >> 5] |= 1u << (a & 31); }
  }
  int sat = 1;
  for (int ew = 0; ew < EW; ew++) if ((got_a[ew] & req_a[ew]) != req_a[ew]) { sat = 0; break; }
  for (uint32_t k = 0; k < kn && !sat; k++) {
    uint32_t u = cm[k], su = gc_s(C, u);
    int ltu = gc_lt(C, u), deg = gc_deg(C, ltu);
    const uint32_t *r2 = adj(su);
    for (uint32_t x = 0; x < r2[0]; x++) {
      const uint32_t *ed = r2 + 1 + (uint64_t)x * ES;
      if (has_eaa && !eaa_ok(su, ed, C->eaa)) continue;
      int in_c = 0;
      if (C->K == 1) in_c = C->gcomp[ed[0]] == cid;
      else for (int ki = 0; ki < deg && !in_c; ki++) { uint32_t wu = gc_id(C, ed[0], gc_nx(C, ltu, ki)); in_c = wu != NONE && C->gcomp[wu] == cid; }
      if (!in_c) continue;
      for (int ew = 0; ew < EW; ew++) got_a[ew] |= ed[1 + ew];
      sat = 1;
      for (int ew = 0; ew < EW; ew++) if ((got_a[ew] & req_a[ew]) != req_a[ew]) { sat = 0; break; }
      if (sat) break;
    }
  }
  return sat;
}

static int gscc_sf(const gctx_t *C, uint32_t cid, const uint32_t *cm, uint32_t kn,
                   const uint64_t *aes_m, const uint64_t *wf_en_m, const uint32_t *req_a, int all_wf,
                   uint64_t *bad_e_m) {
  const tl_glive *G = tl_spec.glive;
  int has_aes = C->aes[0] > 0, has_aea = C->aea[0] > 0, has_eaa = C->eaa[0] > 0, nsf = C->sf[0], EW = ES - 1;
  if (kn == 1) {
    uint32_t v = cm[0], s = gc_s(C, v);
    if (!gc_self(C, gc_lt(C, v)) || (has_eaa && !eaa_ok(s, NULL, C->eaa))) return 0;
    if (C->K > 1) for (int p = 0; p < C->np; p++) if (!C->ful[(uint64_t)gc_t(C, v) * (uint64_t)C->np + (uint64_t)p]) return 0;
    if (has_aes && !eas_ok(s, aes_m)) return 0;
    if (has_aea) {
      if (all_wf) {
        const uint64_t *sb = sbits + (uint64_t)s * (uint64_t)SW;
        for (int sw = 0; sw < SW; sw++) if (sb[sw] & wf_en_m[sw]) return 0;
      } else for (int i = 0; i < C->aea[0]; i++) if (!gabit(s, NULL, C->aea[1 + i])) return 0;
    }
    for (int f = 0; f < nsf; f++) {
      int e = C->sf[1 + 2 * f], a = C->sf[2 + 2 * f];
      if (!sbit(s, e) && !gabit(s, NULL, a)) return 0;
    }
    return 1;
  }
  if (C->K > 1) for (int p = 0; p < C->np; p++) {
    int f = 0;
    for (uint32_t k = 0; k < kn && !f; k++) f = C->ful[(uint64_t)gc_t(C, cm[k]) * (uint64_t)C->np + (uint64_t)p];
    if (!f) return 0;
  }
  uint64_t got_s[SW ? SW : 1], all_en[SW ? SW : 1], stut_s[SW ? SW : 1];
  int need_stut = (has_aea && !all_wf) || (nsf && G->nstut);
  if (has_aes) memset(got_s, 0, sizeof got_s);
  memset(all_en, 0xFF, sizeof all_en);
  if (need_stut) memset(stut_s, 0, sizeof stut_s);
  for (uint32_t k = 0; k < kn; k++) {
    uint32_t u = cm[k], su = gc_s(C, u);
    const uint64_t *sb = sbits + (uint64_t)su * (uint64_t)SW;
    if (has_aes) for (int sw = 0; sw < SW; sw++) got_s[sw] |= sb[sw];
    for (int sw = 0; sw < SW; sw++) all_en[sw] &= sb[sw];
    if (need_stut && (!has_eaa || eaa_ok(su, NULL, C->eaa))) {
      int ltu = gc_lt(C, u), has_st = C->K == 1;
      for (int ki = 0; !has_st && ki < gc_deg(C, ltu); ki++) {
        uint32_t wu = gc_id(C, su, gc_nx(C, ltu, ki));
        has_st = wu != NONE && C->gcomp[wu] == cid;
      }
      if (has_st) for (int sw = 0; sw < SW; sw++) stut_s[sw] |= sb[sw];
    }
  }
  if (has_aes) for (int sw = 0; sw < SW; sw++) if ((got_s[sw] & aes_m[sw]) != aes_m[sw]) return 0;
  uint32_t got_a[EW ? EW : 1], req_tot[EW ? EW : 1];
  memset(got_a, 0, sizeof got_a);
  for (int ew = 0; ew < EW; ew++) req_tot[ew] = req_a[ew];
  for (int i = 0; i < C->aea[0]; i++) {
    int a = C->aea[1 + i];
    if (G->ap_kind[a] == 1) { int e = G->ap_en[a]; if (!((all_en[e >> 6] >> (e & 63)) & 1u)) got_a[a >> 5] |= 1u << (a & 31); }
    else if (G->ap_kind[a] == 0) { int st = GSP + G->ap_stut[a]; if ((stut_s[st >> 6] >> (st & 63)) & 1u) got_a[a >> 5] |= 1u << (a & 31); }
  }
  for (int f = 0; f < nsf; f++) {
    int e = C->sf[1 + 2 * f], a = C->sf[2 + 2 * f];
    if ((all_en[e >> 6] >> (e & 63)) & 1u) continue;
    req_tot[a >> 5] |= 1u << (a & 31);
    if (G->ap_kind[a] == 1) { int en = G->ap_en[a]; if (!((all_en[en >> 6] >> (en & 63)) & 1u)) got_a[a >> 5] |= 1u << (a & 31); }
    else if (G->ap_kind[a] == 0) { int st = GSP + G->ap_stut[a]; if ((stut_s[st >> 6] >> (st & 63)) & 1u) got_a[a >> 5] |= 1u << (a & 31); }
  }
  int sat = 1;
  for (int ew = 0; ew < EW; ew++) if ((got_a[ew] & req_tot[ew]) != req_tot[ew]) { sat = 0; break; }
  for (uint32_t k = 0; k < kn && !sat; k++) {
    uint32_t u = cm[k], su = gc_s(C, u);
    int ltu = gc_lt(C, u), deg = gc_deg(C, ltu);
    const uint32_t *r2 = adj(su);
    for (uint32_t x = 0; x < r2[0]; x++) {
      const uint32_t *ed = r2 + 1 + (uint64_t)x * ES;
      if (has_eaa && !eaa_ok(su, ed, C->eaa)) continue;
      int in_c = 0;
      if (C->K == 1) in_c = C->gcomp[ed[0]] == cid;
      else for (int ki = 0; ki < deg && !in_c; ki++) { uint32_t wu = gc_id(C, ed[0], gc_nx(C, ltu, ki)); in_c = wu != NONE && C->gcomp[wu] == cid; }
      if (!in_c) continue;
      for (int ew = 0; ew < EW; ew++) got_a[ew] |= ed[1 + ew];
      sat = 1;
      for (int ew = 0; ew < EW; ew++) if ((got_a[ew] & req_tot[ew]) != req_tot[ew]) { sat = 0; break; }
      if (sat) break;
    }
  }
  if (sat) return 1;
  for (int ew = 0; ew < EW; ew++) if ((got_a[ew] & req_a[ew]) != req_a[ew]) return 0;
  memset(bad_e_m, 0, (size_t)(SW ? SW : 1) * sizeof(uint64_t));
  for (int f = 0; f < nsf; f++) {
    int e = C->sf[1 + 2 * f], a = C->sf[2 + 2 * f];
    if (!((all_en[e >> 6] >> (e & 63)) & 1u) && !((got_a[a >> 5] >> (a & 31)) & 1u))
      bad_e_m[e >> 6] |= 1ull << (e & 63);
  }
  return -1;
}

static __attribute__((noinline)) int gcheck_sf_run(
    const gctx_t *C, uint32_t *gidx, uint32_t *gstk, uint32_t *gcomp, gframe_t *gcs,
    const uint8_t *reach, const int *t_univ, int t0, int has_eas, int has_eaa, int all_wf,
    const uint64_t *aes_m, const uint64_t *eas_m, const uint64_t *wf_en_m, const uint32_t *req_a,
    uint8_t **acc_bits_p, uint64_t *abcap_p, uint32_t **work_p, uint32_t **outb_p, uint32_t **sb_p,
    uint64_t *wcap_p, gseg_t **segs_p, uint64_t *segcap_p, uint32_t *max_cid_p) {
  uint32_t nn = C->nn;
  int K = C->K, nt = C->nt;
  const int *eaa = C->eaa;
  const int *const *acc_nx = C->acc_nx;
  const uint32_t *id = C->id, *gst = C->gst, *gtn = C->gtn;
  if ((uint64_t)nn + 1 > *wcap_p) {
    *wcap_p = (uint64_t)nn + 1;
    *work_p = realloc(*work_p, *wcap_p * 4);
    *outb_p = realloc(*outb_p, *wcap_p * 4);
    *sb_p = realloc(*sb_p, *wcap_p * 4);
    if (!*work_p || !*outb_p || !*sb_p) { perror("realloc"); exit(75); }
  }
  uint32_t *work = *work_p, *outb = *outb_p, *sb = *sb_p;
  memset(gidx, 0, (size_t)nn * 4); memset(gcomp, 0, (size_t)nn * 4);
  uint32_t nw = 0;
  if (K == 1) {
    for (uint32_t r = 0; r < nn; r++) {
      int ok = t_univ[t0] ? (parent[r] != HOLE) : ((reach[((uint64_t)r * (uint64_t)nt + (uint64_t)t0) >> 3] >> (((uint64_t)r * (uint64_t)nt + (uint64_t)t0) & 7)) & 1u);
      if (ok && (!has_eas || eas_ok(r, eas_m))) { work[nw++] = r; gcomp[r] = 1; }
    }
  } else {
    for (uint32_t r = 0; r < nn; r++) { work[nw++] = r; gcomp[r] = 1; }
  }
  uint32_t tagc = 1;
  uint64_t nseg = 0;
  int any_acc = 0;
  if (nw) {
    if (!*segcap_p) { *segcap_p = 64; *segs_p = malloc(*segcap_p * sizeof(gseg_t)); if (!*segs_p) { perror("malloc"); exit(75); } }
    (*segs_p)[nseg++] = (gseg_t){0, nw, 1};
  }
  while (nseg) {
    gseg_t sg = (*segs_p)[--nseg];
    uint32_t tg = sg.tg, cnt = 0, top = 0, outn = 0, nb = 0;
    for (uint32_t ri = 0; ri < sg.n; ri++) {
      uint32_t r = work[sg.s + ri];
      if (gidx[r]) continue;
      uint32_t csp = 0;
      gidx[r] = ++cnt; gcs[csp++] = (gframe_t){r, cnt, 0}; gstk[top++] = r;
      while (csp) {
        uint32_t v = gcs[csp - 1].v, w = NONE;
        if (K == 1) {
          const uint32_t *rec = adj(v);
          if (gcs[csp - 1].pos < rec[0]) {
            const uint32_t *ed = rec + 1 + gcs[csp - 1].pos++ * ES;
            uint32_t s1 = ed[0];
            if (gcomp[s1] != tg || (has_eaa && !eaa_ok(v, ed, eaa))) continue;
            w = s1;
          }
        } else {
          uint32_t s = gst[v];
          int lt = (int)gtn[v], deg = acc_nx[lt][0];
          const uint32_t *rec = adj(s);
          if (gcs[csp - 1].pos < (uint64_t)(rec[0] + 1) * (uint64_t)deg) {
            uint64_t pos = gcs[csp - 1].pos++;
            int64_t x = (int64_t)(pos / (uint64_t)deg) - 1;
            int ki = (int)(pos % (uint64_t)deg);
            const uint32_t *ed = x < 0 ? NULL : rec + 1 + (uint64_t)x * ES;
            if (ki == 0 && has_eaa && !eaa_ok(s, ed, eaa)) { gcs[csp - 1].pos += (uint64_t)(deg - 1); continue; }
            w = id[(uint64_t)(x < 0 ? s : ed[0]) * (uint64_t)K + (uint64_t)acc_nx[lt][1 + ki]];
            if (w == NONE || gcomp[w] != tg) continue;
          }
        }
        if (w != NONE) {
          if (!gidx[w]) { gidx[w] = ++cnt; gstk[top++] = w; gcs[csp++] = (gframe_t){w, cnt, 0}; }
          else if (gidx[w] < gcs[csp - 1].low) gcs[csp - 1].low = gidx[w];
          continue;
        }
        uint32_t vlow = gcs[--csp].low;
        if (csp && vlow < gcs[csp - 1].low) gcs[csp - 1].low = vlow;
        if (vlow != gidx[v]) continue;
        if (tagc >= NONE - 1) tl_fail(75 | TL_LOCAL, "liveness: too many SCCs");
        uint32_t cid = ++tagc, u;
        sb[nb++] = outn;
        do { u = gstk[--top]; gcomp[u] = cid; outb[outn++] = u; } while (u != v);
      }
    }
    memcpy(work + sg.s, outb, (size_t)outn * 4);
    sb[nb] = outn;
    for (uint32_t c = 0; c < nb; c++) {
      uint32_t *cm = work + sg.s + sb[c], kn = sb[c + 1] - sb[c], cid = gcomp[cm[0]];
      uint64_t bad_e_m[SW ? SW : 1];
      int res = gscc_sf(C, cid, cm, kn, aes_m, wf_en_m, req_a, all_wf, bad_e_m);
      if (res == 1) {
        if ((uint64_t)(cid >> 3) >= *abcap_p) {
          uint64_t nc_ = ((uint64_t)(cid >> 3) + 1) * 2;
          *acc_bits_p = realloc(*acc_bits_p, nc_); memset(*acc_bits_p + *abcap_p, 0, nc_ - *abcap_p); *abcap_p = nc_;
        }
        (*acc_bits_p)[cid >> 3] |= (uint8_t)(1u << (cid & 7));
        any_acc = 1;
      } else if (res < 0) {
        uint32_t keep = 0;
        for (uint32_t i = 0; i < kn; i++) {
          uint32_t u = cm[i];
          if (eas_ok(gc_s(C, u), bad_e_m)) { cm[keep++] = u; gidx[u] = 0; }
          else gcomp[u] = 0;
        }
        if (keep) {
          if (nseg == *segcap_p) { *segcap_p *= 2; *segs_p = realloc(*segs_p, *segcap_p * sizeof(gseg_t)); if (!*segs_p) { perror("realloc"); exit(75); } }
          (*segs_p)[nseg++] = (gseg_t){sg.s + sb[c], keep, cid};
        }
      }
    }
  }
  *max_cid_p = tagc;
  return any_acc;
}

static void gcheck(uint64_t N) {
  const tl_glive *G = tl_spec.glive;
  const int *P = G->os;
  int nos = *P++, EW = ES - 1;
  uint64_t scap = N + 1, abcap = 0, wcap = 0, segcap = 0;
  uint32_t *gidx = malloc(scap * 4), *gstk = malloc(scap * 4), *gcomp = malloc(scap * 4);
  uint32_t *work = NULL, *outb = NULL, *sb = NULL;
  gframe_t *gcs = malloc(scap * sizeof(gframe_t));
  gseg_t *segs = NULL;
  uint8_t *acc_bits = NULL;
  for (int o = 0; o < nos; o++) {
    int nt = *P++, ni = *P++, np = *P++, tab = nt >= 0, nscc = 1, t0_def[1] = {0}, univ_def[1] = {1};
    const int *cons = NULL, *t_univ = univ_def, *ful = NULL, **nx = NULL, **scc_nodes = NULL;
    int *scc_sz = NULL;
    if (tab) {
      cons = P; P += nt; t_univ = P; P += nt;
      nx = malloc(((size_t)nt + 1) * sizeof(int *));
      for (int t = 0; t < nt; t++) { nx[t] = P; P += 1 + P[0]; }
      ful = P; P += (size_t)nt * (size_t)np;
      nscc = *P++;
      scc_nodes = malloc(((size_t)nscc + 1) * sizeof(int *));
      scc_sz = malloc(((size_t)nscc + 1) * 4);
      for (int j = 0; j < nscc; j++) { scc_sz[j] = *P++; scc_nodes[j] = P; P += scc_sz[j]; }
    } else {
      nt = 1; ni = 1; np = 0;
      scc_nodes = malloc(sizeof(int *)); scc_sz = malloc(4);
      scc_sz[0] = 1; scc_nodes[0] = t0_def;
    }
    int npem = *P++;
    const int *pems = P;
    for (int i = 0; i < npem; i++) {
      for (int k = 0; k < 4; k++) P += 1 + P[0];
      P += 1 + 2 * P[0];
    }
    if (!nscc || !npem) { free(nx); free(scc_nodes); free(scc_sz); continue; }
    uint8_t *reach = NULL;
    if (tab) {
      int need_bfs = 0;
      for (int j = 0; j < nscc && !need_bfs; j++) for (int k = 0; k < scc_sz[j] && !need_bfs; k++) if (!t_univ[scc_nodes[j][k]]) need_bfs = 1;
      if (need_bfs) {
        uint64_t M = N * (uint64_t)nt;
        if (M >= NONE) tl_fail(75 | TL_LOCAL, "liveness: behaviour graph too large");
        reach = calloc((M + 7) >> 3, 1);
        uint8_t *u_nx = calloc((size_t)nt, 1);
        for (int u = 0; u < nt; u++) if (t_univ[u]) for (int k = 0; k < nx[u][0]; k++) if (!t_univ[nx[u][1 + k]]) u_nx[nx[u][1 + k]] = 1;
        u32v_t rq = {0};
        for (int t = 0; t < nt; t++) if (u_nx[t]) for (uint64_t s = 0; s < N; s++) if (parent[s] != HOLE && (cons[t] < 0 || sbit(s, cons[t]))) {
          uint32_t k = (uint32_t)(s * (uint64_t)nt + (uint64_t)t);
          reach[k >> 3] |= (uint8_t)(1u << (k & 7)); u32v_push(&rq, k);
        }
        free(u_nx);
        for (uint64_t s = 0; s < ninit; s++) for (int t = 0; t < ni; t++) if (!t_univ[t] && (cons[t] < 0 || sbit(s, cons[t]))) {
          uint32_t k = (uint32_t)(s * (uint64_t)nt + (uint64_t)t);
          if (!(reach[k >> 3] >> (k & 7) & 1u)) { reach[k >> 3] |= (uint8_t)(1u << (k & 7)); u32v_push(&rq, k); }
        }
        for (uint64_t h = 0; h < rq.n; h++) {
          uint32_t u = rq.p[h], s = u / (uint32_t)nt;
          const int *ntx = nx[u % (uint32_t)nt];
          const uint32_t *rec = adj(s);
          for (int64_t x = -1; x < (int64_t)rec[0]; x++) {
            uint32_t s1 = x < 0 ? s : rec[1 + (uint64_t)x * ES];
            for (int k = 0; k < ntx[0]; k++) {
              int t1 = ntx[1 + k];
              if (t_univ[t1] || (cons[t1] >= 0 && !sbit(s1, cons[t1]))) continue;
              uint32_t w = s1 * (uint32_t)nt + (uint32_t)t1;
              if (!(reach[w >> 3] >> (w & 7) & 1u)) { reach[w >> 3] |= (uint8_t)(1u << (w & 7)); u32v_push(&rq, w); }
            }
          }
        }
        free(rq.p);
      }
    }
#define IS_REACH(s_, t_) (t_univ[t_] ? (parent[s_] != HOLE) : ((reach[((uint64_t)(s_) * (uint64_t)nt + (uint64_t)(t_)) >> 3] >> (((uint64_t)(s_) * (uint64_t)nt + (uint64_t)(t_)) & 7)) & 1u))
    int *tloc = malloc((size_t)nt * 4);
    for (int sj = 0; sj < nscc; sj++) {
      int K = scc_sz[sj], **acc_nx = NULL;
      const int *tmap = scc_nodes[sj];
      uint8_t *t_self = NULL;
      for (int t = 0; t < nt; t++) tloc[t] = -1;
      for (int lt = 0; lt < K; lt++) tloc[tmap[lt]] = lt;
      if (K > 1) {
        acc_nx = malloc((size_t)K * sizeof(int *)); t_self = calloc((size_t)K, 1);
        for (int lt = 0; lt < K; lt++) {
          const int *ntx = nx[tmap[lt]];
          int *an = malloc(((size_t)ntx[0] + 1) * 4), cnt = 0;
          for (int k = 0; k < ntx[0]; k++) { int lt1 = tloc[ntx[1 + k]]; if (lt1 >= 0) { an[1 + cnt++] = lt1; if (lt1 == lt) t_self[lt] = 1; } }
          an[0] = cnt; acc_nx[lt] = an;
        }
      }
      const int *pm = pems;
      for (int pi = 0; pi < npem; pi++) {
        const int *aes = pm, *eas = aes + 1 + aes[0], *aea = eas + 1 + eas[0], *eaa = aea + 1 + aea[0], *sf = eaa + 1 + eaa[0];
        pm = sf + 1 + 2 * sf[0];
        uint64_t aes_m[SW ? SW : 1], eas_m[SW ? SW : 1], wf_en_m[SW ? SW : 1];
        uint32_t req_a[EW ? EW : 1];
        memset(aes_m, 0, sizeof aes_m); memset(eas_m, 0, sizeof eas_m); memset(wf_en_m, 0, sizeof wf_en_m); memset(req_a, 0, sizeof req_a);
        for (int i = 0; i < aes[0]; i++) aes_m[aes[1 + i] >> 6] |= 1ull << (aes[1 + i] & 63);
        for (int i = 0; i < eas[0]; i++) eas_m[eas[1 + i] >> 6] |= 1ull << (eas[1 + i] & 63);
        int all_wf = 1, has_eas = eas[0] > 0, has_eaa = eaa[0] > 0, nsf = sf[0];
        for (int i = 0; i < aea[0]; i++) {
          int a = aea[1 + i];
          req_a[a >> 5] |= 1u << (a & 31);
          if (G->ap_kind[a] == 1) wf_en_m[G->ap_en[a] >> 6] |= 1ull << (G->ap_en[a] & 63);
          else all_wf = 0;
        }
        uint32_t nn = (uint32_t)N, *id = NULL, *gst = NULL, *gtn = NULL;
        if (K > 1) {
          uint64_t MK = N * (uint64_t)K, cap = 1024;
          if (MK >= NONE) tl_fail(75 | TL_LOCAL, "liveness: behaviour graph too large");
          id = malloc(MK * 4); memset(id, 0xFF, MK * 4);
          gst = malloc(cap * 4); gtn = malloc(cap * 4); nn = 0;
          for (uint64_t s = 0; s < N; s++) if (!has_eas || eas_ok((uint32_t)s, eas_m)) for (int lt = 0; lt < K; lt++) if (IS_REACH(s, tmap[lt])) {
            if (nn == cap) { cap *= 2; gst = realloc(gst, cap * 4); gtn = realloc(gtn, cap * 4); }
            id[s * (uint64_t)K + (uint64_t)lt] = nn; gst[nn] = (uint32_t)s; gtn[nn] = (uint32_t)lt; nn++;
          }
          if ((uint64_t)nn + 1 > scap) {
            scap = (uint64_t)nn + 1;
            gidx = realloc(gidx, scap * 4); gstk = realloc(gstk, scap * 4);
            gcomp = realloc(gcomp, scap * 4); gcs = realloc(gcs, scap * sizeof(gframe_t));
          }
        }
        gctx_t C = {N, tab, nt, ni, np, K, cons, ful, tmap, tloc, nx, (const int *const *)acc_nx, t_self, id, gst, gtn, gcomp, aes, aea, eaa, sf, nn};
        int any_acc = 0, t0 = tmap[0];
        uint32_t max_cid = 0;
        if (acc_bits) memset(acc_bits, 0, abcap);
        if (!nsf) {
          memset(gidx, 0, (size_t)nn * 4); memset(gcomp, 0xFF, (size_t)nn * 4);
          uint32_t cnt = 0, top = 0, ncomp = 0;
          for (uint32_t r = 0; r < nn; r++) {
            if (gidx[r] || (K == 1 && (!IS_REACH(r, t0) || (has_eas && !eas_ok(r, eas_m))))) continue;
            uint32_t csp = 0;
            gidx[r] = ++cnt; gcs[csp++] = (gframe_t){r, cnt, 0}; gstk[top++] = r;
            while (csp) {
              uint32_t v = gcs[csp - 1].v, w = NONE;
              if (K == 1) {
                const uint32_t *rec = adj(v);
                if (gcs[csp - 1].pos < rec[0]) {
                  const uint32_t *ed = rec + 1 + gcs[csp - 1].pos++ * ES;
                  uint32_t s1 = ed[0];
                  if (!IS_REACH(s1, t0) || (has_eas && !eas_ok(s1, eas_m)) || (has_eaa && !eaa_ok(v, ed, eaa))) continue;
                  w = s1;
                }
              } else {
                uint32_t s = gst[v];
                int lt = (int)gtn[v], deg = acc_nx[lt][0];
                const uint32_t *rec = adj(s);
                if (gcs[csp - 1].pos < (uint64_t)(rec[0] + 1) * (uint64_t)deg) {
                  uint64_t pos = gcs[csp - 1].pos++;
                  int64_t x = (int64_t)(pos / (uint64_t)deg) - 1;
                  int ki = (int)(pos % (uint64_t)deg);
                  const uint32_t *ed = x < 0 ? NULL : rec + 1 + (uint64_t)x * ES;
                  if (ki == 0 && has_eaa && !eaa_ok(s, ed, eaa)) { gcs[csp - 1].pos += (uint64_t)(deg - 1); continue; }
                  w = id[(uint64_t)(x < 0 ? s : ed[0]) * (uint64_t)K + (uint64_t)acc_nx[lt][1 + ki]];
                  if (w == NONE) continue;
                }
              }
              if (w != NONE) {
                if (!gidx[w]) { gidx[w] = ++cnt; gstk[top++] = w; gcs[csp++] = (gframe_t){w, cnt, 0}; }
                else if (gcomp[w] == NONE && gidx[w] < gcs[csp - 1].low) gcs[csp - 1].low = gidx[w];
                continue;
              }
              uint32_t vlow = gcs[--csp].low;
              if (csp && vlow < gcs[csp - 1].low) gcs[csp - 1].low = vlow;
              if (vlow != gidx[v]) continue;
              uint32_t cid = ncomp++, top0 = top, u;
              do { u = gstk[--top]; gcomp[u] = cid; } while (u != v);
              if (gscc_ok(&C, cid, gstk + top, top0 - top, aes_m, wf_en_m, req_a, all_wf)) {
                if ((uint64_t)(cid >> 3) >= abcap) {
                  uint64_t nc_ = ((uint64_t)(cid >> 3) + 1) * 2;
                  acc_bits = realloc(acc_bits, nc_); memset(acc_bits + abcap, 0, nc_ - abcap); abcap = nc_;
                }
                acc_bits[cid >> 3] |= (uint8_t)(1u << (cid & 7));
                any_acc = 1;
              }
            }
          }
          max_cid = ncomp;
        } else {
          any_acc = gcheck_sf_run(&C, gidx, gstk, gcomp, gcs, reach, t_univ, t0, has_eas, has_eaa, all_wf,
                                  aes_m, eas_m, wf_en_m, req_a, &acc_bits, &abcap, &work, &outb, &sb,
                                  &wcap, &segs, &segcap, &max_cid);
        }
        if (any_acc) {
          uint64_t need = ((uint64_t)max_cid >> 3) + 1;
          if (need > abcap) {
            acc_bits = realloc(acc_bits, need);
            if (!acc_bits) { perror("realloc"); exit(75); }
            memset(acc_bits + abcap, 0, need - abcap);
            abcap = need;
          }
          glasso_emit(&C, acc_bits);
        }
        free(id); free(gst); free(gtn);
      }
      if (acc_nx) { for (int lt = 0; lt < K; lt++) free(acc_nx[lt]); free(acc_nx); free(t_self); }
    }
#undef IS_REACH
    free(tloc); free(reach); free(nx); free(scc_nodes); free(scc_sz);
  }
  free(acc_bits); free(gidx); free(gstk); free(gcomp); free(gcs); free(work); free(outb); free(sb); free(segs);
}

static void live_check(void) {
  uint64_t N = atomic_load(&nalloc);
  printf("Checking temporal properties for the complete state space with %llu total distinct states\n", (unsigned long long)N);
  fflush(stdout);
  gcheck(N);
}

#define DKB 6
#define DK (1u << DKB)
#define DKMAX 0xFFFFFFull
#define DROOT UINT64_MAX
#define DHOLE (UINT64_MAX - 1)
#define DCH 256u
static int DW, DKW, ddone, nlev, flcap, dL;
static size_t RS, VS, DWS, DWO, DGO;
static uint64_t DMEM, dprev, dbcap0;
static atomic_uint dvchk;
static uint64_t dblim;

static uint64_t davail(void) {
  uint64_t v = tl_val_bytes();
  return v < DMEM / 4 * 3 ? DMEM - v : DMEM / 4;
}

static const char *ddir;
typedef struct { int fd; uint64_t off[DK + 1]; } drun_t;
static drun_t *druns;
static uint64_t druns_n, druns_cap;
static pthread_mutex_t drun_mu = PTHREAD_MUTEX_INITIALIZER;
static int vfd[DK];
static uint64_t vn[DK];
static int *flfd;
static uint64_t *fln;
static _Atomic uint64_t *dblk;
static uint64_t *drb, *droff;
static int dP, *drfd;
static _Atomic uint64_t *drlen;
static _Atomic uint64_t dnext, dbk, drk, dnew_n, ev_key = UINT64_MAX, dwr, drd, dlive, dpeak;
static int ev_type;
static uint8_t *ev_rec;
static atomic_int evlk, dtermed;
typedef struct { int set; _Atomic int64_t v; uint64_t lvl, gen; uint32_t *w; } dmx_t;
static dmx_t *dmx;
static atomic_int dmxlk;
static __thread int djon, demit, dmerging, dperr;
static __thread uint32_t dpact, dvact;
static __thread int dcollect;
static __thread uint64_t dcn, dccap;
static __thread uint8_t *dcw;
static __thread uint64_t dvk;
static __thread uint64_t dcur_key, dbn, dbcap, dnloc;
static __thread const uint8_t *dcur_w;
static __thread sigjmp_buf djb;
static __thread uint8_t *dbuf, *drbuf;
typedef struct { uint64_t k, i; } dkv_t;
static __thread dkv_t *dkva, *dkvt;
typedef struct { uint8_t *b; size_t n; } dst_t;
static __thread dst_t *dstage;
static size_t dstcap;

static _Noreturn void dio_fail(const char *what) {
  perror(what);
  fflush(stdout);
  _exit(75);
}

static int dtmp(void) {
  size_t n = strlen(ddir) + 16;
  char *p = malloc(n);
  if (!p) dio_fail("malloc");
  snprintf(p, n, "%s/tlac-XXXXXX", ddir);
  int fd = mkstemp(p);
  if (fd < 0) dio_fail("TLAC_DISK");
  unlink(p);
  free(p);
  return fd;
}

static void dlive_add(int64_t n) {
  uint64_t v = atomic_fetch_add(&dlive, (uint64_t)n) + (uint64_t)n, o = atomic_load(&dpeak);
  while (n > 0 && v > o && !atomic_compare_exchange_weak(&dpeak, &o, v)) {}
}

static void dwrite(int fd, const void *b, size_t n, uint64_t off) {
  const char *c = b;
  atomic_fetch_add_explicit(&dwr, n, memory_order_relaxed);
  while (n) {
    ssize_t w = pwrite(fd, c, n, (off_t)off);
    if (w < 0) { if (errno == EINTR) continue; dio_fail("TLAC_DISK write"); }
    c += w; n -= (size_t)w; off += (uint64_t)w;
  }
}

static void dread(int fd, void *b, size_t n, uint64_t off) {
  char *c = b;
  atomic_fetch_add_explicit(&drd, n, memory_order_relaxed);
  while (n) {
    ssize_t r = pread(fd, c, n, (off_t)off);
    if (r < 0) { if (errno == EINTR) continue; dio_fail("TLAC_DISK read"); }
    if (r == 0) { errno = EIO; dio_fail("TLAC_DISK short read"); }
    c += r; n -= (size_t)r; off += (uint64_t)r;
  }
}

static void *dmap(size_t n) {
  void *p = mmap(NULL, n ? n : 1, PROT_READ | PROT_WRITE, MAP_PRIVATE | MAP_ANONYMOUS | MAP_NORESERVE, -1, 0);
  if (p == MAP_FAILED) dio_fail("mmap");
  return p;
}

static void *dalloc(size_t n) {
  void *p = malloc(n ? n : 1);
  if (!p) dio_fail("malloc");
  return p;
}

static inline uint64_t dhash(const uint8_t *w) { return shash_nw((const uint32_t *)w, DKW); }
static inline uint64_t dgen(const uint8_t *r) { uint64_t g; memcpy(&g, r + DGO, 8); return g; }
static inline int dcmp(uint64_t ha, const uint8_t *a, uint64_t hb, const uint8_t *b) {
  if (ha != hb) return ha < hb ? -1 : 1;
  return memcmp(a, b, VS);
}

static void dradix(dkv_t *a, dkv_t *t, uint64_t n) {
  uint64_t *c = dalloc(65536 * 8);
  dkv_t *src = a, *dst = t;
  for (int s = 0; s < 64; s += 16) {
    memset(c, 0, 65536 * 8);
    for (uint64_t i = 0; i < n; i++) c[(src[i].k >> s) & 0xFFFF]++;
    if (n && c[(src[0].k >> s) & 0xFFFF] == n) continue;
    uint64_t sum = 0;
    for (int d = 0; d < 65536; d++) { uint64_t x = c[d]; c[d] = sum; sum += x; }
    for (uint64_t i = 0; i < n; i++) dst[c[(src[i].k >> s) & 0xFFFF]++] = src[i];
    dkv_t *x = src; src = dst; dst = x;
  }
  if (src != a) memcpy(a, src, n * sizeof(dkv_t));
  free(c);
}

static void dsort_words(dkv_t *a, uint64_t n, const uint8_t *base, size_t sz) {
  for (uint64_t i = 0; i < n;) {
    uint64_t j = i + 1;
    while (j < n && a[j].k == a[i].k) j++;
    for (uint64_t x = i + 1; x < j; x++) {
      dkv_t v = a[x];
      uint64_t y = x;
      while (y > i) {
        const uint8_t *pa = base + a[y - 1].i * sz, *pb = base + v.i * sz;
        int c = memcmp(pa, pb, VS);
        if (c < 0 || (c == 0 && (!DWO || sz != RS || dgen(pa) <= dgen(pb)))) break;
        a[y] = a[y - 1]; y--;
      }
      a[y] = v;
    }
    i = j;
  }
}

typedef struct { int fd; uint8_t *b; size_t cap, n; uint64_t off; } dw_t;
static void dw_init(dw_t *w, int fd, size_t sz) {
  w->fd = fd; w->cap = ((1u << 20) / sz + 1) * sz; w->n = 0; w->off = 0;
  w->b = dalloc(w->cap);
}
static inline void dw_put(dw_t *w, const void *p, size_t sz) {
  if (w->n + sz > w->cap) { dwrite(w->fd, w->b, w->n, w->off); w->off += w->n; w->n = 0; }
  memcpy(w->b + w->n, p, sz);
  w->n += sz;
}
static void dw_done(dw_t *w) {
  if (w->n) dwrite(w->fd, w->b, w->n, w->off);
  w->off += w->n;
  free(w->b);
}

typedef struct { int fd; uint64_t off, end; uint8_t *b; size_t cap, pos, len, sz; const uint8_t *cur; uint64_t h; } dr_t;
static int dr_next(dr_t *r) {
  if (r->pos + r->sz > r->len) {
    if (r->off >= r->end) { r->cur = NULL; return 0; }
    size_t n = r->end - r->off < r->cap ? (size_t)(r->end - r->off) : r->cap;
    dread(r->fd, r->b, n, r->off);
    r->off += n; r->len = n; r->pos = 0;
  }
  r->cur = r->b + r->pos;
  r->pos += r->sz;
  r->h = dhash(r->cur);
  return 1;
}
static void dr_init(dr_t *r, int fd, uint64_t off, uint64_t end, size_t sz, size_t cap) {
  r->fd = fd; r->off = off; r->end = end; r->sz = sz; r->cap = cap; r->pos = r->len = 0;
  r->b = dalloc(cap);
  dr_next(r);
}

static void dev_record(uint64_t key, int type, const uint8_t *w) {
  if (key >= atomic_load(&ev_key)) return;
  lock(&evlk);
  if (key < atomic_load(&ev_key)) {
    ev_type = type;
    if (w) { memcpy(ev_rec, w, DWS); uint64_t g = key >> 1; memcpy(ev_rec + DWS, &g, 8); }
    atomic_store(&ev_key, key);
  }
  unlock(&evlk);
}

static void disk_fail(void) {
  if (!djon) return;
  djon = 0;
  if (dprobe) { dperr = 1; dpact = tl_actseq; }
  else if (dmerging) dev_record(dcur_key, 1, dcur_w);
  else {
    uint64_t k = demit ? dk : cur_succ;
    if (k > DKMAX) k = DKMAX;
    dev_record((((uint64_t)head_ix << 24 | k) << 1) | (uint64_t)(demit && tl_phase == PH_ACT), 0, NULL);
  }
  siglongjmp(djb, 1);
}

static void ddead(void) {
  if (!dprobe) dev_record(((uint64_t)head_ix << 24 | DKMAX) << 1, 0, NULL);
}

static void dspill(void) {
  uint64_t n = dbn;
  if (!n) return;
  dbn = 0;
  for (uint64_t i = 0; i < n; i++) dkva[i] = (dkv_t){dhash(dbuf + i * RS), i};
  dradix(dkva, dkvt, n);
  dsort_words(dkva, n, dbuf, RS);
  drun_t r;
  r.fd = dtmp();
  r.off[0] = 0;
  dw_t w;
  dw_init(&w, r.fd, RS);
  uint64_t cnt = 0, ph = 0;
  unsigned b = 0;
  const uint8_t *prev = NULL;
  for (uint64_t i = 0; i < n; i++) {
    const uint8_t *rec = dbuf + dkva[i].i * RS;
    uint64_t h = dkva[i].k;
    if (prev && h == ph && !memcmp(prev, rec, VS)) continue;
    unsigned bb = (unsigned)(h >> (64 - DKB));
    while (b < bb) r.off[++b] = cnt;
    dw_put(&w, rec, RS);
    cnt++;
    prev = rec;
    ph = h;
    atomic_fetch_add_explicit(&dblk[(dgen(rec) >> 24) >> 10], 1, memory_order_relaxed);
  }
  while (b < DK) r.off[++b] = cnt;
  dw_done(&w);
  dlive_add((int64_t)(cnt * RS));
  pthread_mutex_lock(&drun_mu);
  if (druns_n == druns_cap) {
    druns_cap = druns_cap ? druns_cap * 2 : 64;
    druns = realloc(druns, druns_cap * sizeof(drun_t));
    if (!druns) dio_fail("realloc");
  }
  druns[druns_n++] = r;
  pthread_mutex_unlock(&drun_mu);
}

static void dmax_eval(V *st, uint64_t lvl, uint64_t g, const uint8_t *w) {
  int64_t r[NMAX];
  PHC(PH_MAX, st, (tl_spec.maxv(st, r), 0));
  for (int k = 0; k < NMAX; k++) {
    dmx_t *m = &dmx[k];
    if (m->set && r[k] < atomic_load_explicit(&m->v, memory_order_relaxed)) continue;
    lock(&dmxlk);
    int64_t v = atomic_load(&m->v);
    if (!m->set || r[k] > v || (r[k] == v && (lvl < m->lvl || (lvl == m->lvl && g < m->gen)))) {
      m->set = 1; atomic_store(&m->v, r[k]); m->lvl = lvl; m->gen = g;
      memcpy(m->w, w, DWS);
    }
    unlock(&dmxlk);
    if (mx_has_lim && mx_has_lim[k] && r[k] > mx_lim[k]) {
      V tb[NV ? NV : 1];
      box_persist(st, tb);
      violated_budget_state(k, r[k], mx_lim[k], lvl ? (int64_t)(g >> 24) : -1, lvl ? lvl - 1 : 0, tb);
    }
  }
}

static void dseg_event(void) {
  if (!djon) return;
  disk_fail();
}

static __attribute__((noinline)) void dcheck(const uint8_t *w, uint64_t g) {
  if (sigsetjmp(djb, 1)) {
#ifdef TLAC_LAZY_FCN
    tl_keep_lazy = 0; tl_no_cache = 0;
#endif
    tl_phase = PH_NONE; dmerging = 0; return;
  }
  dcur_key = g << 1;
  dcur_w = w;
  dmerging = 1;
  djon = 1;
  tl_transient_begin();
  V st[2 * NS];
  unpack((const uint32_t *)w, st);
  head_ix = g >> 24;
  int k = tl_spec.ninv ? PHC(PH_INV, st, tl_spec.inv(st)) : -1;
  if (k >= 0) dev_record(dcur_key, 1, w);
  else if (NMAX) dmax_eval(st, (uint64_t)dL + 1, g, w);
  djon = 0;
  dmerging = 0;
}

static int drange(uint64_t p) {
  int lo = 0, hi = dP - 1;
  while (lo < hi) {
    int m = (lo + hi + 1) / 2;
    if (drb[m] <= p) lo = m; else hi = m - 1;
  }
  return lo;
}

static void dst_flush(int r) {
  dst_t *s = &dstage[r];
  if (!s->n) return;
  uint64_t off = atomic_fetch_add(&drlen[r], s->n);
  dwrite(drfd[r], s->b, s->n, off);
  s->n = 0;
}

static void dnew(const uint8_t *cur, uint64_t g) {
  if ((++dnloc & 4095) == 0) tl_qs();
  if ((tl_spec.ninv || NMAX) && (g << 1) < atomic_load_explicit(&ev_key, memory_order_relaxed)) dcheck(cur + DWO, g);
  int r = drange(g >> 24);
  dst_t *s = &dstage[r];
  if (!s->b) s->b = dalloc(dstcap);
  if (s->n + RS > dstcap) dst_flush(r);
  memcpy(s->b + s->n, cur, DGO);
  memcpy(s->b + s->n + DGO, &g, 8);
  s->n += RS;
}

static int dheap_lt(dr_t *cs, int a, int b) { return dcmp(cs[a].h, cs[a].cur, cs[b].h, cs[b].cur) < 0; }
static void dheap_down(dr_t *cs, int *hp, int n, int i) {
  for (;;) {
    int l = 2 * i + 1, r = l + 1, m = i;
    if (l < n && dheap_lt(cs, hp[l], hp[m])) m = l;
    if (r < n && dheap_lt(cs, hp[r], hp[m])) m = r;
    if (m == i) return;
    int x = hp[i]; hp[i] = hp[m]; hp[m] = x;
    i = m;
  }
}

static void dmerge(unsigned b) {
  uint64_t R = druns_n;
  dr_t *cs = dalloc((R + 1) * sizeof(dr_t));
  int *hp = dalloc((R + 1) * sizeof(int));
  uint64_t recs = davail() / ((uint64_t)NT * (R + 2)) / RS;
  if (recs > (4u << 20) / RS) recs = (4u << 20) / RS;
  if (recs < 16) recs = 16;
  size_t cap = (size_t)recs * RS;
  int nh = 0;
  for (uint64_t i = 0; i < R; i++) {
    if (druns[i].off[b + 1] == druns[i].off[b]) continue;
    dr_init(&cs[nh], druns[i].fd, druns[i].off[b] * RS, druns[i].off[b + 1] * RS, RS, cap);
    hp[nh] = nh;
    nh++;
  }
  if (!nh) { free(cs); free(hp); return; }
  for (int i = nh / 2 - 1; i >= 0; i--) dheap_down(cs, hp, nh, i);
  int nc = nh;
  dr_t vr;
  dr_init(&vr, vfd[b], 0, vn[b] * VS, VS, (cap / RS) * VS);
  dw_t vw;
  dw_init(&vw, dtmp(), VS);
  uint64_t nv = 0, curb[(RS + 7) / 8];
  uint8_t *cur = (uint8_t *)curb;
  while (nh) {
    dr_t *c = &cs[hp[0]];
    uint64_t h = c->h, g = dgen(c->cur);
    memcpy(cur, c->cur, DGO);
    do {
      uint64_t g2 = dgen(c->cur);
      if (g2 < g) { g = g2; if (DWO) memcpy(cur, c->cur, DGO); }
      if (dr_next(c)) dheap_down(cs, hp, nh, 0);
      else { hp[0] = hp[--nh]; dheap_down(cs, hp, nh, 0); }
      c = nh ? &cs[hp[0]] : NULL;
    } while (c && c->h == h && !memcmp(c->cur, cur, VS));
    while (vr.cur && dcmp(vr.h, vr.cur, h, cur) < 0) { dw_put(&vw, vr.cur, VS); nv++; dr_next(&vr); }
    if (vr.cur && vr.h == h && !memcmp(vr.cur, cur, VS)) continue;
    dw_put(&vw, cur, VS);
    nv++;
    dnew(cur, g);
  }
  while (vr.cur) { dw_put(&vw, vr.cur, VS); nv++; dr_next(&vr); }
  dw_done(&vw);
  close(vfd[b]);
  dlive_add((int64_t)((nv - vn[b]) * VS));
  vfd[b] = vw.fd;
  vn[b] = nv;
  for (int i = 0; i < nc; i++) free(cs[i].b);
  free(vr.b);
  free(cs);
  free(hp);
}

static void drsort(int r) {
  uint64_t bytes = atomic_load(&drlen[r]), n = bytes / RS;
  if (!n) return;
  uint8_t *in = dalloc(bytes), *out = dalloc(bytes);
  dkv_t *a = dalloc(n * sizeof(dkv_t)), *t = dalloc(n * sizeof(dkv_t));
  dread(drfd[r], in, bytes, 0);
  for (uint64_t i = 0; i < n; i++) a[i] = (dkv_t){dgen(in + i * RS), i};
  dradix(a, t, n);
  for (uint64_t i = 0; i < n; i++) memcpy(out + i * RS, in + a[i].i * RS, RS);
  dwrite(flfd[dL + 1], out, bytes, droff[r] * RS);
  free(in); free(out); free(a); free(t);
}

static uint64_t dcount_lt(uint64_t E) {
  uint64_t c = 0, pe = E >> 25;
  size_t cap = ((1u << 20) / RS + 1) * RS;
  uint8_t *b = dalloc(cap);
  for (int r = 0; r < dP; r++) {
    uint64_t n = atomic_load(&drlen[r]);
    if (drb[r] > pe) break;
    if (r + 1 < dP && drb[r + 1] <= pe) { c += n / RS; continue; }
    for (uint64_t off = 0; off < n; off += cap) {
      size_t m = n - off < cap ? (size_t)(n - off) : cap;
      dread(drfd[r], b, m, off);
      for (size_t i = 0; i < m; i += RS) c += (dgen(b + i) << 1) < E;
    }
  }
  free(b);
  return c;
}

static __attribute__((noinline)) void dprobe_one(uint64_t p, const uint32_t *w) {
  if (sigsetjmp(djb, 1)) {
#ifdef TLAC_LAZY_FCN
    tl_keep_lazy = 0; tl_no_cache = 0;
#endif
    tl_phase = PH_NONE; return;
  }
  djon = 1;
  expand(p, w);
  djon = 0;
}

static __thread jmp_buf dcjb;
static int dcmp_u64(const void *a, const void *b) { uint64_t x = *(const uint64_t *)a, y = *(const uint64_t *)b; return x < y ? -1 : x > y; }
static void dcoll_nested(int code) { (void)code; longjmp(dcjb, 1); }

static int dvis_has(const uint8_t *w, uint64_t h) {
  unsigned b = (unsigned)(h >> (64 - DKB));
  uint64_t lo = 0, hi = vn[b], rb[(RS + 7) / 8];
  while (lo < hi) {
    uint64_t m = lo + (hi - lo) / 2;
    dread(vfd[b], rb, VS, m * VS);
    int c = dcmp(dhash((const uint8_t *)rb), (const uint8_t *)rb, h, w);
    if (!c) return 1;
    if (c < 0) lo = m + 1; else hi = m;
  }
  return 0;
}

static const uint32_t *dread_state(uint64_t p) {
  static __thread uint64_t *pb;
  free(pb);
  pb = dalloc(RS + 8);
  dread(flfd[dtl], pb, RS, p * RS);
  return (const uint32_t *)((const uint8_t *)pb + DWO);
}

static const uint32_t *dreplay_prep(uint64_t p) {
  static __thread uint64_t *pb;
  free(pb);
  pb = dalloc(RS + 8);
  dread(flfd[dtl], pb, RS, p * RS);
  uint64_t vk = dk, g0 = tstat[tid].gen;
  V cur[2 * NS], s1[2 * NS];
  dcn = 0;
  dcollect = 1;
  int sv = ocap;
  ocap = 2;
  tl_nested_hook = dcoll_nested;
  if (!setjmp(dcjb)) {
    tl_transient_begin();
    unpack((const uint32_t *)((const uint8_t *)pb + DWO), cur);
    memset(s1, 0xFF, (size_t)(2 * NS) * sizeof(V));
    cur_succ = 0;
    tl_aid = -1;
    tl_phase = PH_NEXT;
    tl_spec.next(cur, s1);
  }
#ifdef TLAC_LAZY_FCN
  else { tl_keep_lazy = 0; tl_no_cache = 0; }
#endif
  tl_nested_hook = NULL;
  dcollect = 0;
  ocap = sv;
  tstat[tid].gen = g0;
  uint64_t n = 0;
  for (uint64_t i = 0; i < dcn; i++) { uint64_t k; memcpy(&k, dcw + i * RS + DGO, 8); if (k + 1 > n) n = k + 1; }
  free(dun);
  dun = dalloc(n + 1);
  memset(dun, 1, n + 1);
  dunn = n;
  uint64_t *ch = dalloc((dcn + 1) * 16), nc = 0;
  for (uint64_t i = 0; i < dcn; i++) {
    const uint8_t *r = dcw + i * RS;
    uint64_t k, h = dhash(r);
    memcpy(&k, r + DGO, 8);
    if (k == vk) { dun[k] = 0; continue; }
    if (!dvis_has(r, h)) continue;
    dun[k] = 0;
    ch[2 * nc] = h; ch[2 * nc + 1] = i; nc++;
  }
  if (nc) {
    qsort(ch, nc, 16, dcmp_u64);
    size_t cap = ((1u << 20) / RS + 1) * RS;
    uint8_t *b = dalloc(cap);
    for (int r = 0; r < dP; r++) {
      uint64_t len = atomic_load(&drlen[r]);
      for (uint64_t off = 0; off < len; off += cap) {
        size_t m = len - off < cap ? (size_t)(len - off) : cap;
        dread(drfd[r], b, m, off);
        for (size_t j = 0; j < m; j += RS) {
          uint64_t h = dhash(b + j), lo = 0, hi = nc;
          while (lo < hi) { uint64_t mid = (lo + hi) / 2; if (ch[2 * mid] < h) lo = mid + 1; else hi = mid; }
          for (uint64_t c = lo; c < nc && ch[2 * c] == h; c++) {
            const uint8_t *cw = dcw + ch[2 * c + 1] * RS;
            if (memcmp(cw, b + j, VS)) continue;
            uint64_t k;
            memcpy(&k, cw + DGO, 8);
            dun[k] = dgen(b + j) >= (p << 24 | k);
          }
        }
      }
    }
    free(b);
  }
  free(ch);
  return (const uint32_t *)((const uint8_t *)pb + DWO);
}

static _Noreturn void dreport(uint64_t E) {
  int t = ev_type;
  dshow = dprev + dcount_lt(t == 1 ? ((E >> 25) + 1) << 25 : E);
  in_search = 1;
  dtl = dL;
  uint64_t rb[(RS + 7) / 8];
  if (t == 1) {
    uint64_t g;
    memcpy(&g, ev_rec + DWS, 8);
    head_ix = g >> 24;
    V st[2 * NS];
    tl_transient_begin();
    unpack((const uint32_t *)ev_rec, st);
    dk = g & 0xFFFFFF;
    dshow = dprev + dcount_lt(E) + 1;
    int k = tl_spec.ninv ? PHC(PH_INV, st, tl_spec.inv(st)) : -1;
    if (k >= 0) {
      dread(flfd[dL], rb, RS, head_ix * RS);
      dprobe = 1;
      dperr = 0;
      dvk = g & 0xFFFFFF;
      dvact = UINT32_MAX;
      dprobe_one(head_ix, (const uint32_t *)((const uint8_t *)rb + DWO));
      dprobe = 0;
      head_ix = g >> 24;
      tl_transient_begin();
      unpack((const uint32_t *)ev_rec, st);
      if (dperr && dpact == dvact) trunc_ix = head_ix;
      violated_inv(k, (int64_t)head_ix, st);
    }
    if (NMAX) { int64_t r[NMAX]; PHC(PH_MAX, st, (tl_spec.maxv(st, r), 0)); }
  } else {
    uint64_t p = E >> 25;
    dread(flfd[dL], rb, RS, p * RS);
    dimm = 1;
    expand(p, (const uint32_t *)((const uint8_t *)rb + DWO));
  }
  tl_fail(75 | TL_LOCAL, "TLAC_DISK: a violation found on disk did not reproduce");
}

static void dprint_trace(int64_t last, const V *extra) {
  uint32_t *ws = dalloc((size_t)(dtl + 1) * DWS);
  uint64_t pos = (uint64_t)last, rb[(RS + 7) / 8];
  for (int l = dtl; l >= 0; l--) {
    dread(flfd[l], rb, RS, pos * RS);
    memcpy(ws + (size_t)l * DW, (const uint8_t *)rb + DWO, DWS);
    pos = dgen((const uint8_t *)rb) >> 24;
  }
  for (int l = 0; l <= dtl; l++) print_packed(l + 1, ws + (size_t)l * DW, l == 0);
  if (extra) print_state(dtl + 2, extra, 0);
  free(ws);
}

static void dprint_trace_act(int64_t last, uint64_t dlvl, const V *extra_box, const char *act) {
  if (last < 0) {
    if (extra_box) print_vars_act(1, extra_box, 1, act);
    return;
  }
  int tl = (int)dlvl;
  uint32_t *ws = dalloc((size_t)(tl + 1) * DWS);
  uint64_t pos = (uint64_t)last, rb[(RS + 7) / 8];
  for (int l = tl; l >= 0; l--) {
    dread(flfd[l], rb, RS, pos * RS);
    memcpy(ws + (size_t)l * DW, (const uint8_t *)rb + DWO, DWS);
    pos = dgen((const uint8_t *)rb) >> 24;
  }
  for (int l = 0; l <= tl; l++) print_packed(l + 1, ws + (size_t)l * DW, l == 0);
  if (extra_box) print_vars_act(tl + 2, extra_box, 0, act);
  free(ws);
}

static void json_trace_disk(FILE *f, int64_t last, uint64_t dlvl, const V *extra_box, const char *act) {
  fputc('[', f);
  if (last < 0) {
    if (extra_box) json_state_obj(f, 1, extra_box, act ? act : "Initial predicate");
    fputc(']', f);
    return;
  }
  int tl = (int)dlvl;
  uint32_t *ws = dalloc((size_t)(tl + 1) * DWS);
  uint64_t pos = (uint64_t)last, rb[(RS + 7) / 8];
  for (int l = tl; l >= 0; l--) {
    dread(flfd[l], rb, RS, pos * RS);
    memcpy(ws + (size_t)l * DW, (const uint8_t *)rb + DWO, DWS);
    pos = dgen((const uint8_t *)rb) >> 24;
  }
  for (int l = 0; l <= tl; l++) {
    if (l) fputc(',', f);
    json_packed_obj(f, l + 1, ws + (size_t)l * DW, l == 0 ? "Initial predicate" : NULL);
  }
  if (extra_box) {
    fputc(',', f);
    json_state_obj(f, tl + 2, extra_box, act);
  }
  fputc(']', f);
  free(ws);
}

static void dmax_json(FILE *f) {
  for (int k = 0; k < NMAX; k++) {
    if (k) fputc(',', f);
    dmx_t *m = &dmx[k];
    fputs("{\"name\":", f); json_str(f, tl_spec.maxnames[k]);
    if (mx_has_lim && mx_has_lim[k]) fprintf(f, ",\"limit\":%lld", (long long)mx_lim[k]);
    else fputs(",\"limit\":null", f);
    if (!m->set) {
      fputs(",\"has_value\":false,\"max\":null,\"exceeded\":false,\"trace\":[]}", f);
      continue;
    }
    int64_t mv = atomic_load(&m->v);
    int exc = mx_has_lim && mx_has_lim[k] && mv > mx_lim[k];
    fprintf(f, ",\"has_value\":true,\"max\":%lld,\"exceeded\":%s,\"trace\":", (long long)mv, exc ? "true" : "false");
    V st[NS ? NS : 1], tb[NV ? NV : 1];
    unpack(m->w, st);
    box_persist(st, tb);
    if (!m->lvl) json_trace_disk(f, -1, 0, tb, "Initial predicate");
    else json_trace_disk(f, (int64_t)(m->gen >> 24), m->lvl - 1, tb, NULL);
    fputc('}', f);
  }
}

static void dmax_print(void) {
  for (int k = 0; k < NMAX; k++) {
    dmx_t *m = &dmx[k];
    if (!m->set) continue;
    printf("Maximum of %s: %d%s\n", tl_spec.maxnames[k], (int)atomic_load(&m->v), bfsdone ? "" : " (lower bound)");
    if (!m->lvl) { print_packed(1, m->w, 1); continue; }
    V st[2 * NS];
    unpack(m->w, st);
    dtl = (int)m->lvl - 1;
    dprint_trace((int64_t)(m->gen >> 24), st);
  }
}

static void dfinish(void) {
  unsigned long hwm = 0;
  char ln[256];
  FILE *f = fopen("/proc/self/status", "r");
  if (f) { while (fgets(ln, sizeof ln, f)) if (sscanf(ln, "VmHWM: %lu", &hwm) == 1) break; fclose(f); }
  printf("Disk: peak %llu MB, written %llu MB, read %llu MB, peak RSS %lu MB\n", (unsigned long long)(atomic_load(&dpeak) >> 20),
         (unsigned long long)(atomic_load(&dwr) >> 20), (unsigned long long)(atomic_load(&drd) >> 20), hwm >> 10);
}

static void dterm(void) {
  if (atomic_exchange(&dtermed, 1)) { tl_offline(); for (;;) pause(); }
  printf("Terminated.\n");
  finish(143);
}

static void dvalcheck(void) {
  if (atomic_fetch_add(&dvchk, 1) & 15) return;
  uint64_t v = tl_val_bytes();
  if (v <= DMEM / 4 * 3 || v <= (256ull << 20)) return;
  if (atomic_exchange(&dtermed, 1)) { tl_offline(); for (;;) pause(); }
  printf("TLAC_DISK: interned values need %llu MB, over three quarters of TLAC_DISK_MEM (%llu MB); disk mode keeps values in memory\n",
         (unsigned long long)(v >> 20), (unsigned long long)(DMEM >> 20));
  finish(75);
}

static __attribute__((noinline)) void dexp_one(uint64_t i, const uint32_t *w) {
  if (sigsetjmp(djb, 1)) {
#ifdef TLAC_LAZY_FCN
    tl_keep_lazy = 0; tl_no_cache = 0;
#endif
    tl_phase = PH_NONE; demit = 0; return;
  }
  djon = 1;
  expand(i, w);
  djon = 0;
}

static void dset_blim(void) {
  uint64_t b = davail() / (uint64_t)NT / (RS + 2 * sizeof(dkv_t));
  dblim = b < 64 ? 64 : b > dbcap0 ? dbcap0 : b;
}

static void dlevel_alloc(uint64_t n) {
  uint64_t nb = (n >> 10) + 1;
  free((void *)dblk);
  dblk = calloc(nb, sizeof(uint64_t));
  if (!dblk) dio_fail("calloc");
  if (n >= (1ull << 39)) tl_fail(75 | TL_LOCAL, "TLAC_DISK: more than 2^39 states in one level");
}

static void dpush_level(int fd, uint64_t n) {
  if (nlev == flcap) {
    flcap = flcap ? flcap * 2 : 64;
    flfd = realloc(flfd, (size_t)flcap * sizeof(int));
    fln = realloc(fln, (size_t)flcap * sizeof(uint64_t));
    if (!flfd || !fln) dio_fail("realloc");
  }
  flfd[nlev] = fd;
  fln[nlev++] = n;
}

static void dsetup_ranges(void) {
  uint64_t nL = fln[dL], nb = (nL >> 10) + 1;
  uint64_t avail = davail();
  uint64_t T = avail / ((uint64_t)NT * (2 * RS + 2 * sizeof(dkv_t)));
  if (T < 256) T = 256;
  free(drb);
  drb = dalloc((nb + 2) * sizeof(uint64_t));
  dP = 0;
  drb[0] = 0;
  uint64_t acc = 0;
  for (uint64_t j = 0; j < nb; j++) {
    acc += atomic_load(&dblk[j]);
    if (acc >= T && j + 1 < nb) { drb[++dP] = (j + 1) << 10; acc = 0; }
  }
  dP++;
  drfd = realloc(drfd, (size_t)dP * sizeof(int));
  free((void *)drlen);
  drlen = calloc((size_t)dP, sizeof(uint64_t));
  droff = realloc(droff, (size_t)dP * sizeof(uint64_t));
  if (!drfd || !drlen || !droff) dio_fail("alloc");
  for (int r = 0; r < dP; r++) drfd[r] = dtmp();
  uint64_t c = avail / (8 * (uint64_t)NT * (uint64_t)dP);
  if (c < 64 * RS) c = 64 * RS;
  if (c > (1u << 20)) c = 1u << 20;
  dstcap = (size_t)(c / RS) * RS;
  atomic_store(&dbk, 0);
  atomic_store(&dnew_n, 0);
}

static void dlevel_end(void) {
  uint64_t E = atomic_load(&ev_key), nn = atomic_load(&dnew_n);
  if (E != UINT64_MAX) dreport(E);
  uint64_t tot = 0;
  for (int r = 0; r < dP; r++) { droff[r] = tot; tot += atomic_load(&drlen[r]) / RS; dlive_add((int64_t)atomic_load(&drlen[r])); }
  if (tot != nn) tl_fail(75 | TL_LOCAL, "TLAC_DISK: lost states");
  if (!nn) { ddone = 1; dqueue = 0; return; }
  dpush_level(dtmp(), nn);
  dlive_add((int64_t)(nn * RS));
  atomic_store(&drk, 0);
}

static void dlevel_next(void) {
  for (uint64_t i = 0; i < druns_n; i++) { close(druns[i].fd); dlive_add(-(int64_t)(druns[i].off[DK] * RS)); }
  druns_n = 0;
  for (int r = 0; r < dP; r++) { close(drfd[r]); dlive_add(-(int64_t)atomic_load(&drlen[r])); }
  dprev += fln[dL + 1];
  dshow = dprev;
  dL++;
  dqueue = fln[dL];
  dlevel_alloc(fln[dL]);
  dset_blim();
  atomic_store(&dnext, 0);
  double t = elapsed();
  if (t - last_progress >= 60) {
    last_progress = t;
    printf("Progress: ");
    stats_line();
    fflush(stdout);
  }
}

static int dbar(void) { return pthread_barrier_wait(&bar) == PTHREAD_BARRIER_SERIAL_THREAD; }

static void drelease(void) {
  madvise(dbuf, dbcap * RS, MADV_DONTNEED);
  madvise(dkva, dbcap * sizeof(dkv_t), MADV_DONTNEED);
  madvise(dkvt, dbcap * sizeof(dkv_t), MADV_DONTNEED);
}

static void *dworker(void *arg) {
  tid = (int)(intptr_t)arg;
  if (tid) stack_guard();
  dsearch = 1;
  if (sigsetjmp(so_jb, 1)) { so_armed = 0; tl_fail_so(); }
  so_armed = 1;
  tl_thread_init();
  tl_flush_hook = disk_fail;
  ocap = 2;
  dbcap = dbcap0;
  dbuf = dmap(dbcap * RS);
  dkva = dmap(dbcap * sizeof(dkv_t));
  dkvt = dmap(dbcap * sizeof(dkv_t));
  drbuf = dalloc((size_t)DCH * RS);
#ifndef TLAC_NOFAST
  if (!tl_spec.view && (tl_spec.nsym || ALL_TYPED)) {
    if (NW == 1) { rflt1 = dalloc(RFLT_N * 4); rflt_on = 1; }
    else if (NW == 2) { rflt2 = dalloc(RFLT_N * 8); rflt_on = 1; }
    else if (NW >= 1 && NW <= 4) { rflt4 = dalloc(RFLT4_N * 16); rflt_on = 1; }
  }
#endif
  for (;;) {
    uint64_t nL = fln[dL];
    int fd = flfd[dL];
    for (;;) {
      uint64_t c = atomic_fetch_add(&dnext, DCH);
      if (c >= nL) break;
      tl_qs();
      if (term) dterm();
      dvalcheck();
      if (c > atomic_load(&ev_key) >> 25) continue;
      uint64_t e = c + DCH < nL ? c + DCH : nL;
      dread(fd, drbuf, (size_t)(e - c) * RS, c * RS);
      for (uint64_t i = c; i < e; i++) {
        const uint8_t *rec = drbuf + (i - c) * RS;
        if (dgen(rec) == DHOLE) continue;
        if (i > atomic_load_explicit(&ev_key, memory_order_relaxed) >> 25) break;
        dexp_one(i, (const uint32_t *)(rec + DWO));
      }
    }
    dspill();
    drelease();
    tl_offline();
    if (dbar()) dsetup_ranges();
    dbar();
    dstage = calloc((size_t)dP, sizeof(dst_t));
    if (!dstage) dio_fail("calloc");
    dnloc = 0;
    uint64_t n0 = 0;
    for (;;) {
      uint64_t b = atomic_fetch_add(&dbk, 1);
      if (b >= DK) break;
      tl_qs();
      if (term) dterm();
      uint64_t before = dnloc;
      dmerge((unsigned)b);
      n0 += dnloc - before;
    }
    for (int r = 0; r < dP; r++) { dst_flush(r); free(dstage[r].b); }
    free(dstage);
    atomic_fetch_add(&dnew_n, n0);
    tl_offline();
    if (dbar()) dlevel_end();
    dbar();
    if (ddone) break;
    for (;;) {
      uint64_t r = atomic_fetch_add(&drk, 1);
      if (r >= (uint64_t)dP) break;
      if (term) dterm();
      drsort((int)r);
    }
    tl_offline();
    if (dbar()) dlevel_next();
    dbar();
  }
  return NULL;
}

static void dinit(void) {
  DISK = 1;
  tl_flush_hook = disk_fail;
  DW = NW ? NW : 1;
  DWS = (size_t)DW * 4;
  if (tl_spec.view) { DKW = 1; VS = 4; DWO = 4; DGO = 4 + DWS; RS = DGO + 8; }
  else { DKW = DW; VS = DWS; DWO = 0; DGO = DWS; RS = DWS + 8; }
  ev_rec = dalloc(DWS + 8);
  dbcap0 = DMEM / (uint64_t)NT / (RS + 2 * sizeof(dkv_t));
  if (dbcap0 < 64) dbcap0 = 64;
  dset_blim();
  uint64_t n = ninit, k = 0;
  int fd = dtmp();
  dw_t w;
  dw_init(&w, fd, RS);
  uint64_t rb[(RS + 7) / 8];
  uint8_t *vw = dalloc(n * VS + 8);
  memset(rb, 0, sizeof rb);
  for (uint64_t i = 0; i < n; i++) {
    uint64_t g = parent[i] == HOLE ? DHOLE : DROOT;
    if (DWO) memcpy(rb, &views[i], 4);
    if (NW) memcpy((uint8_t *)rb + DWO, states + i * NW, DWS);
    memcpy((uint8_t *)rb + DGO, &g, 8);
    dw_put(&w, rb, RS);
    if (g != DHOLE) memcpy(vw + k++ * VS, rb, VS);
  }
  dw_done(&w);
  dpush_level(fd, n);
  dlive_add((int64_t)(n * RS));
  dkv_t *a = dalloc(k * sizeof(dkv_t) + 16), *t = dalloc(k * sizeof(dkv_t) + 16);
  for (uint64_t i = 0; i < k; i++) a[i] = (dkv_t){dhash(vw + i * VS), i};
  dradix(a, t, k);
  dsort_words(a, k, vw, VS);
  uint64_t i = 0;
  for (unsigned b = 0; b < DK; b++) {
    dw_t bw;
    dw_init(&bw, dtmp(), VS);
    uint64_t c = 0;
    while (i < k && (unsigned)(a[i].k >> (64 - DKB)) == b) { dw_put(&bw, vw + a[i].i * VS, VS); i++; c++; }
    dw_done(&bw);
    vfd[b] = bw.fd;
    vn[b] = c;
  }
  dlive_add((int64_t)(k * VS));
  free(a); free(t); free(vw);
  dprev = dshow = k;
  dqueue = n;
  dlevel_alloc(n);
  if (NMAX) {
    dmx = calloc((size_t)NMAX, sizeof(dmx_t));
    if (!dmx) dio_fail("calloc");
    for (int j = 0; j < NMAX; j++) {
      dmx[j].w = dalloc(DWS);
      memset(dmx[j].w, 0, DWS);
      uint64_t b = atomic_load(&mx[j].best);
      if (!b) continue;
      dmx[j].set = 1;
      atomic_store(&dmx[j].v, (int32_t)((uint32_t)(b >> 32) ^ 0x80000000u));
      dmx[j].lvl = 0;
      dmx[j].gen = (uint64_t)mx[j].ref;
      if (NW) memcpy(dmx[j].w, states + (uint64_t)mx[j].ref * NW, DWS);
    }
  }
}

static void disk_emit(V *s0, V *s1, int chk) {
  tstat[tid].gen++;
  uint64_t k = cur_succ++;
  if (dprobe) { if (k == dvk) dvact = tl_actseq; return; }
  if (k >= DKMAX) tl_fail(75 | TL_LOCAL, "TLAC_DISK: a state has more than %llu successors", (unsigned long long)(DKMAX - 1));
  uint64_t g = (uint64_t)head_ix << 24 | k, key = g << 1;
  if (dcollect) {
    if (chk) for (int i = 0; i < NS; i++) if (s1[i] == VNONE) return;
  } else {
    if (!dimm && key >= atomic_load_explicit(&ev_key, memory_order_relaxed)) return;
    dk = k;
  }
  demit = 1;
  if (chk) for (int i = 0; i < NS; i++) if (s1[i] == VNONE) unassigned_fail(s1);
  if (tl_spec.cons) {
    uint64_t m = TL_MARK();
    if (!cons_ph(s1) || !acons_ph(s0, s1)) {
      if (dcollect) goto rel;
      for (int i = 0; i < NS; i++) if (s1[i] == VOOT) { if (dimm) outside(s1, 0, 1); dev_record(key, 0, NULL); goto rel; }
      int kk = PHC(PH_INV, s1, tl_spec.inv(s1));
      if (kk >= 0) { if (dimm) violated_inv(kk, (int64_t)head_ix, s1); dev_record(key, 0, NULL); goto rel; }
      kk = PHC(PH_ACT, s1, tl_spec.act(s0, s1));
      if (kk >= 0) { if (dimm) violated_act(kk, (int64_t)head_ix, s1); dev_record(key | 1, 0, NULL); }
    rel:
      TL_REL0(m);
      demit = 0;
      return;
    }
    TL_REL0(m);
  }
  V psb[NS], *ps;
  uint32_t w[NW ? NW : 1];
  w[0] = 0;
  int ok = persist_and_pack(s1, psb, &ps, w, 0, 0);
  if (!ok) {
    if (dcollect) { demit = 0; return; }
    if (dimm) outside(s1, 0, 0);
    dev_record(key, 0, NULL);
    demit = 0;
    return;
  }
  V vw = 0;
  if (tl_spec.view) {
    uint64_t vm = TL_MARK();
    vw = tl_persist(v_norm(PHC(PH_VIEW, ps, tl_spec.view(ps))));
    TL_REL0(vm);
  }
  if (dcollect) {
    if (dcn == dccap) { dccap = dccap ? dccap * 2 : 64; dcw = realloc(dcw, dccap * RS); if (!dcw) dio_fail("realloc"); }
    if (DWO) memcpy(dcw + dcn * RS, &vw, 4);
    memcpy(dcw + dcn * RS + DWO, w, DWS);
    memcpy(dcw + dcn * RS + DGO, &k, 8);
    dcn++;
    demit = 0;
    return;
  }
  if (__builtin_expect(NAMAX, 0) && !dprobe) amax_eval_vals(s0, ps, (int64_t)head_ix, (uint64_t)dL, NULL);
  if (!dimm && !(rflt_on && rflt_hit(w, shash(w)))) {
    if (dbn >= dblim) dspill();
    uint8_t *r = dbuf + dbn * RS;
    if (DWO) memcpy(r, &vw, 4);
    memcpy(r + DWO, w, DWS);
    memcpy(r + DGO, &g, 8);
    dbn++;
  }
  if (tl_spec.nact) {
    uint64_t m = TL_MARK();
    int kk = PHC(PH_ACT, s1, tl_spec.act(s0, s1));
    if (kk >= 0) { if (dimm) violated_act(kk, (int64_t)head_ix, s1); dev_record(key | 1, 0, NULL); }
    TL_REL0(m);
  }
  demit = 0;
}

static void oracle_disk_sample(void) {
  int nl = bfsdone ? nlev : dL;
  uint8_t *rb = dalloc((size_t)DCH * RS);
  if (NMAX && bfsdone) {
    for (int l = 0; l < nlev; l++) {
      for (uint64_t off = 0; off < fln[l]; off += DCH) {
        uint64_t m = fln[l] - off < DCH ? fln[l] - off : DCH;
        dread(flfd[l], rb, (size_t)m * RS, off * RS);
        for (uint64_t j = 0; j < m; j++) {
          const uint8_t *rec = rb + j * RS;
          if (dgen(rec) == DHOLE) continue;
          fputs("MS", ofp);
          opacked((const uint32_t *)(rec + DWO));
          fputc('\n', ofp);
        }
      }
    }
    for (int k = 0; k < NMAX; k++) {
      dmx_t *m = &dmx[k];
      if (!m->set) fprintf(ofp, "MX\t%d\t0\t0\n", k);
      else {
        fprintf(ofp, "MX\t%d\t1\t%lld", k, (long long)atomic_load(&m->v));
        opacked(m->w);
        fputc('\n', ofp);
      }
    }
  }
  if (NAMAX && bfsdone) {
    uint64_t rbuf[(RS + 7) / 8];
    for (int k = 0; k < NAMAX; k++) {
      if (!amx[k].n) fprintf(ofp, "AMX\t%d\t0\t0\n", k);
      else {
        const amx_ent_t *e = &amx[k].top[0];
        dread(flfd[e->dlvl], rbuf, RS, (uint64_t)e->from_ix * RS);
        fprintf(ofp, "AMX\t%d\t1\t%lld", k, (long long)e->val);
        opacked((const uint32_t *)((const uint8_t *)rbuf + DWO));
        ovals(e->to_box);
        fputc('\n', ofp);
      }
    }
  }
  uint64_t cnt = 0;
  for (int l = 0; l < nl; l++) {
    if (l > 0) { cnt += fln[l]; continue; }
    for (uint64_t off = 0; off < fln[0]; off += DCH) {
      uint64_t m = fln[0] - off < DCH ? fln[0] - off : DCH;
      dread(flfd[0], rb, (size_t)m * RS, off * RS);
      for (uint64_t j = 0; j < m; j++) if (dgen(rb + j * RS) != DHOLE) cnt++;
    }
  }
  double p = cnt ? orate / (double)cnt : 0;
  uint64_t r = (uint64_t)time(NULL) ^ ((uint64_t)getpid() << 32) ^ 0x9e3779b97f4a7c15ull;
  tl_flush_hook = NULL;
  for (int l = 0; l < nl; l++) {
    for (uint64_t off = 0; off < fln[l]; off += DCH) {
      uint64_t m = fln[l] - off < DCH ? fln[l] - off : DCH;
      dread(flfd[l], rb, (size_t)m * RS, off * RS);
      for (uint64_t j = 0; j < m; j++) {
        const uint8_t *rec = rb + j * RS;
        if (dgen(rec) == DHOLE) continue;
        r = mix64(r + 0x9e3779b97f4a7c15ull);
        if ((double)(r >> 11) * 0x1.0p-53 >= p) continue;
        V cur[2 * NS], s1[2 * NS];
        unpack((const uint32_t *)(rec + DWO), cur);
        fputc('S', ofp);
        oslots(cur);
        fputc('\n', ofp);
        tl_transient_begin();
        memset(s1, 0xFF, (size_t)(2 * NS) * sizeof(V));
        ocap = 1;
        tl_spec.next(cur, s1);
        ocap = 0;
        fputs(".\n", ofp);
      }
    }
  }
  free(rb);
}

static int wg_find_amax(const char *name) {
  for (int k = 0; k < NAMAX; k++) if (strcmp(tl_spec.amaxnames[k], name) == 0) return k;
  fprintf(stderr, "unknown action-level TLAC_MAX metric: %s\n", name);
  exit(2);
}

static int wg_find_act(const char *name) {
  for (int a = 0; a < tl_spec.nactops; a++) if (strcmp(tl_spec.actopnames[a], name) == 0) return a;
  fprintf(stderr, "unknown action name in TLAC_WORK_MACRO: %s\n", name);
  exit(2);
}

static void wgraph_write_json(FILE *f);

static void wgraph_init(void) {
  const char *eb = getenv("TLAC_WORK_BURST");
  const char *ec = getenv("TLAC_WORK_CYCLE");
  const char *em = getenv("TLAC_WORK_MACRO");
  if ((!eb || !*eb) && (!ec || !*ec) && (!em || !*em)) return;
  if (NAMAX <= 0) {
    fprintf(stderr, "TLAC_WORK_* requires at least one action-level metric in TLAC_MAX\n");
    exit(2);
  }
  wg_nact = amx_nact();
  if (eb && *eb) {
    const char *col = strchr(eb, ':');
    if (col) {
      char *mn = strndup(eb, (size_t)(col - eb));
      if (!mn) { perror("strndup"); exit(75); }
      wg_burst_m = wg_find_amax(mn);
      free(mn);
      wg_burst_k = atoi(col + 1);
    } else {
      wg_burst_m = 0;
      wg_burst_k = atoi(eb);
    }
    if (wg_burst_k < 1) { fprintf(stderr, "invalid TLAC_WORK_BURST: %s\n", eb); exit(2); }
    const char *bl = getenv("TLAC_WORK_BURST_LIMIT");
    if (bl && *bl) { wg_burst_has_lim = 1; wg_burst_lim = strtoll(bl, NULL, 10); }
  }
  if (ec && *ec) {
    wg_cycle_on = 1;
    if (strcmp(ec, "1") == 0) {
      wg_cycle_m = 0;
      wg_cycle_cost_m = -1;
    } else {
      const char *sl = strchr(ec, '/');
      if (sl) {
        char *mn = strndup(ec, (size_t)(sl - ec));
        if (!mn) { perror("strndup"); exit(75); }
        wg_cycle_m = wg_find_amax(mn);
        free(mn);
        wg_cycle_cost_m = wg_find_amax(sl + 1);
      } else {
        wg_cycle_m = wg_find_amax(ec);
        wg_cycle_cost_m = -1;
      }
    }
    const char *cl = getenv("TLAC_WORK_CYCLE_LIMIT");
    if (cl && *cl) { wg_cycle_has_lim = 1; wg_cycle_lim = strtod(cl, NULL); }
  }
  if (em && *em) {
    wg_macro_on = 1;
    wg_ext_act = calloc((size_t)wg_nact, 1);
    if (!wg_ext_act) { perror("calloc"); exit(75); }
    const char *acts = em;
    const char *col = strchr(em, ':');
    if (col) {
      char *mn = strndup(em, (size_t)(col - em));
      if (!mn) { perror("strndup"); exit(75); }
      wg_macro_m = wg_find_amax(mn);
      free(mn);
      acts = col + 1;
    } else {
      wg_macro_m = 0;
    }
    char *dup = strdup(acts);
    if (!dup) { perror("strdup"); exit(75); }
    int n_ext = 0;
    char *p = dup;
    while (*p) {
      while (*p == ' ' || *p == '\t' || *p == ',') p++;
      if (!*p) break;
      char *end = strchr(p, ',');
      if (end) *end = '\0';
      char *e2 = p + strlen(p);
      while (e2 > p && (e2[-1] == ' ' || e2[-1] == '\t')) *--e2 = '\0';
      if (*p) { wg_ext_act[wg_find_act(p)] = 1; n_ext++; }
      p = end ? end + 1 : p + strlen(p);
    }
    free(dup);
    if (!n_ext) { fprintf(stderr, "TLAC_WORK_MACRO requires at least one external action name\n"); exit(2); }
    const char *ml = getenv("TLAC_WORK_MACRO_LIMIT");
    if (ml && *ml) { wg_macro_has_lim = 1; wg_macro_lim = strtoll(ml, NULL, 10); }
  }
  WGRAPH = 1;
  welogs = calloc((size_t)NT, sizeof(welog_t));
  wg_rbuf = calloc((size_t)NT * (size_t)NAMAX, sizeof(int64_t));
  if (!welogs || !wg_rbuf) { perror("calloc"); exit(75); }
  wgraph_json_hook = wgraph_write_json;
}

static void wgraph_record(uint32_t from, uint32_t to, int aid, const int64_t *r) {
  welog_t *l = &welogs[tid];
  if (l->n == l->cap) {
    uint64_t nc = l->cap ? l->cap * 2 : 1024;
    l->p = realloc(l->p, (size_t)nc * sizeof(wedge_t));
    if (!l->p) { perror("realloc"); exit(75); }
    l->cap = nc;
  }
  int a = (aid >= 0 && aid < wg_nact) ? aid : 0;
  wedge_t e;
  e.from = from;
  e.to = to;
  e.act_id = a;
  e.w_b = wg_burst_m >= 0 ? (int32_t)r[wg_burst_m] : 0;
  e.w_c = wg_cycle_m >= 0 ? (int32_t)r[wg_cycle_m] : 0;
  e.w_cost = wg_cycle_cost_m >= 0 ? (int32_t)r[wg_cycle_cost_m] : 1;
  e.w_m = wg_macro_m >= 0 ? (int32_t)r[wg_macro_m] : 0;
  if (wg_cycle_cost_m >= 0 && e.w_cost < 0) tl_fail(75 | TL_LOCAL, "TLAC_WORK_CYCLE cost metric must be non-negative");
  l->p[l->n++] = e;
}

static void wg_tarjan(uint32_t N, const uint64_t *head, const wedge_t *E,
                      const uint8_t *node_ok, const uint8_t *edge_ok,
                      uint32_t *comp, uint32_t *comp_sz, uint32_t *ncomp_out) {
  uint32_t *idx = calloc(N, sizeof(uint32_t));
  uint32_t *low = calloc(N, sizeof(uint32_t));
  uint32_t *tstk = malloc((size_t)N * sizeof(uint32_t));
  uint8_t *on = calloc(N, 1);
  uint32_t *cu = malloc((size_t)N * sizeof(uint32_t));
  uint64_t *ce = malloc((size_t)N * sizeof(uint64_t));
  if (!idx || !low || !tstk || !on || !cu || !ce) { perror("malloc"); exit(75); }
  for (uint32_t i = 0; i < N; i++) comp[i] = UINT32_MAX;
  uint32_t timer = 0, tsp = 0, nc = 0;
  for (uint32_t s = 0; s < N; s++) {
    if ((node_ok && !node_ok[s]) || idx[s]) continue;
    uint32_t sp = 0;
    cu[sp] = s; ce[sp] = head[s]; sp++;
    idx[s] = low[s] = ++timer;
    tstk[tsp++] = s; on[s] = 1;
    while (sp > 0) {
      uint32_t u = cu[sp - 1];
      uint64_t ei = ce[sp - 1], end = head[u + 1];
      while (ei < end && ((edge_ok && !edge_ok[ei]) || (node_ok && !node_ok[E[ei].to]))) ei++;
      if (ei < end) {
        ce[sp - 1] = ei + 1;
        uint32_t v = E[ei].to;
        if (!idx[v]) {
          idx[v] = low[v] = ++timer;
          tstk[tsp++] = v; on[v] = 1;
          cu[sp] = v; ce[sp] = head[v]; sp++;
        } else if (on[v]) {
          if (idx[v] < low[u]) low[u] = idx[v];
        }
      } else {
        sp--;
        if (sp > 0) {
          uint32_t pu = cu[sp - 1];
          if (low[u] < low[pu]) low[pu] = low[u];
        }
        if (low[u] == idx[u]) {
          comp_sz[nc] = 0;
          for (;;) {
            uint32_t w = tstk[--tsp];
            on[w] = 0;
            comp[w] = nc;
            comp_sz[nc]++;
            if (w == u) break;
          }
          nc++;
        }
      }
    }
  }
  *ncomp_out = nc;
  free(idx); free(low); free(tstk); free(on); free(cu); free(ce);
}

static inline int64_t wg_ew(const wedge_t *e, int kind) {
  return kind == 0 ? (int64_t)e->w_c : (int64_t)e->w_m;
}

static inline int64_t wg_ec(const wedge_t *e, int use_cost) {
  return use_cost ? (int64_t)e->w_cost : 1ll;
}

static int wg_scc_pos_cycle(uint32_t sn, const uint32_t *nodes, const uint64_t *head, const wedge_t *E,
                            const uint8_t *edge_ok, const int32_t *lmap, int scaled, int64_t num, int64_t den,
                            int use_cost, int kind, wedge_t **out_cyc, size_t *out_len) {
  for (uint32_t lu = 0; lu < sn; lu++) {
    uint32_t u = nodes[lu];
    for (uint64_t ei = head[u]; ei < head[u + 1]; ei++) {
      if ((edge_ok && !edge_ok[ei]) || E[ei].to != u) continue;
      int64_t w = wg_ew(&E[ei], kind);
      int64_t c = wg_ec(&E[ei], use_cost);
      __int128 sw = scaled ? ((__int128)w * (__int128)den - (__int128)c * (__int128)num) : (__int128)w;
      if (sw > 0) {
        wedge_t *cy = malloc(sizeof(wedge_t));
        if (!cy) { perror("malloc"); exit(75); }
        cy[0] = E[ei];
        *out_cyc = cy;
        *out_len = 1;
        return 1;
      }
    }
  }
  if (sn <= 1) return 0;
  __int128 *dist = calloc(sn, sizeof(__int128));
  uint64_t *pe = malloc((size_t)sn * sizeof(uint64_t));
  uint32_t *cnt = calloc(sn, sizeof(uint32_t));
  uint8_t *inq = malloc(sn);
  uint32_t qcap = sn + 1;
  uint32_t *q = malloc((size_t)qcap * sizeof(uint32_t));
  if (!dist || !pe || !cnt || !inq || !q) { perror("malloc"); exit(75); }
  uint32_t qh = 0, qt = 0;
  for (uint32_t i = 0; i < sn; i++) { pe[i] = UINT64_MAX; inq[i] = 1; q[qt++] = i; }
  int found = 0;
  uint32_t hit = 0;
  while (qh != qt) {
    uint32_t lu = q[qh++];
    if (qh == qcap) qh = 0;
    inq[lu] = 0;
    uint32_t u = nodes[lu];
    for (uint64_t ei = head[u]; ei < head[u + 1]; ei++) {
      if (edge_ok && !edge_ok[ei]) continue;
      int32_t lv = lmap[E[ei].to];
      if (lv < 0) continue;
      int64_t w = wg_ew(&E[ei], kind);
      int64_t c = wg_ec(&E[ei], use_cost);
      __int128 sw = scaled ? ((__int128)w * (__int128)den - (__int128)c * (__int128)num) : (__int128)w;
      __int128 nd = dist[lu] + sw;
      if (nd > dist[lv]) {
        dist[lv] = nd;
        pe[lv] = ei;
        cnt[lv] = cnt[lu] + 1;
        if (cnt[lv] >= sn) { found = 1; hit = (uint32_t)lv; goto done; }
        if (!inq[lv]) {
          q[qt++] = (uint32_t)lv;
          if (qt == qcap) qt = 0;
          inq[lv] = 1;
        }
      }
    }
  }
done:
  if (found) {
    uint32_t x = hit;
    for (uint32_t i = 0; i < sn; i++) x = (uint32_t)lmap[E[pe[x]].from];
    wedge_t *rev = malloc((size_t)sn * sizeof(wedge_t));
    if (!rev) { perror("malloc"); exit(75); }
    size_t len = 0;
    uint32_t cur = x;
    do {
      uint64_t ei = pe[cur];
      rev[len++] = E[ei];
      cur = (uint32_t)lmap[E[ei].from];
    } while (cur != x && len < sn);
    wedge_t *cy = malloc(len * sizeof(wedge_t));
    if (!cy) { perror("malloc"); exit(75); }
    for (size_t i = 0; i < len; i++) cy[i] = rev[len - 1 - i];
    free(rev);
    *out_cyc = cy;
    *out_len = len;
  }
  free(dist); free(pe); free(cnt); free(inq); free(q);
  return found;
}

static void wg_rotate_cycle(wedge_t *cy, size_t len) {
  if (len <= 1) return;
  size_t best = 0;
  for (size_t i = 1; i < len; i++) if (cy[i].from < cy[best].from) best = i;
  if (!best) return;
  wedge_t *tmp = malloc(len * sizeof(wedge_t));
  if (!tmp) { perror("malloc"); exit(75); }
  for (size_t i = 0; i < len; i++) tmp[i] = cy[(best + i) % len];
  memcpy(cy, tmp, len * sizeof(wedge_t));
  free(tmp);
}

static int wg_scc_max_ratio(uint32_t sn, const uint32_t *nodes, const uint64_t *head, const wedge_t *E,
                            const int32_t *lmap, int use_cost,
                            int64_t *out_num, int64_t *out_den, wedge_t **out_cyc, size_t *out_len) {
  uint64_t seed_e = UINT64_MAX;
  for (uint32_t lu = 0; lu < sn && seed_e == UINT64_MAX; lu++) {
    uint32_t u = nodes[lu];
    for (uint64_t ei = head[u]; ei < head[u + 1]; ei++) {
      if (lmap[E[ei].to] < 0) continue;
      if (wg_ec(&E[ei], use_cost) > 0) { seed_e = ei; break; }
    }
  }
  if (seed_e == UINT64_MAX) return 0;

  wedge_t *best_cyc = NULL;
  size_t best_len = 0;
  int64_t best_num = 0, best_den = 1;
  {
    uint32_t src = (uint32_t)lmap[E[seed_e].to];
    uint32_t dst = (uint32_t)lmap[E[seed_e].from];
    if (src == dst) {
      best_cyc = malloc(sizeof(wedge_t));
      if (!best_cyc) { perror("malloc"); exit(75); }
      best_cyc[0] = E[seed_e];
      best_len = 1;
      best_num = E[seed_e].w_c;
      best_den = wg_ec(&E[seed_e], use_cost);
    } else {
      uint64_t *pe = malloc((size_t)sn * sizeof(uint64_t));
      uint8_t *vis = calloc(sn, 1);
      uint32_t *q = malloc((size_t)sn * sizeof(uint32_t));
      if (!pe || !vis || !q) { perror("malloc"); exit(75); }
      uint32_t qh = 0, qt = 0;
      vis[src] = 1; q[qt++] = src;
      while (qh < qt && !vis[dst]) {
        uint32_t lu = q[qh++];
        uint32_t u = nodes[lu];
        for (uint64_t ei = head[u]; ei < head[u + 1]; ei++) {
          int32_t lv = lmap[E[ei].to];
          if (lv < 0 || vis[lv]) continue;
          vis[lv] = 1;
          pe[lv] = ei;
          q[qt++] = (uint32_t)lv;
          if ((uint32_t)lv == dst) break;
        }
      }
      wedge_t *rev = malloc((size_t)(sn + 1) * sizeof(wedge_t));
      if (!rev) { perror("malloc"); exit(75); }
      size_t plen = 0;
      uint32_t cur = dst;
      while (cur != src) {
        uint64_t ei = pe[cur];
        rev[plen++] = E[ei];
        cur = (uint32_t)lmap[E[ei].from];
      }
      best_len = plen + 1;
      best_cyc = malloc(best_len * sizeof(wedge_t));
      if (!best_cyc) { perror("malloc"); exit(75); }
      best_cyc[0] = E[seed_e];
      best_num = E[seed_e].w_c;
      best_den = wg_ec(&E[seed_e], use_cost);
      for (size_t i = 0; i < plen; i++) {
        best_cyc[1 + i] = rev[plen - 1 - i];
        best_num += best_cyc[1 + i].w_c;
        best_den += wg_ec(&best_cyc[1 + i], use_cost);
      }
      free(rev); free(pe); free(vis); free(q);
    }
  }

  uint64_t *pi = malloc((size_t)sn * sizeof(uint64_t));
  uint32_t *pnext = malloc((size_t)sn * sizeof(uint32_t));
  double *eta = malloc((size_t)sn * sizeof(double));
  double *dist = malloc((size_t)sn * sizeof(double));
  uint8_t *st = malloc(sn);
  uint32_t *chain = malloc((size_t)sn * sizeof(uint32_t));
  if (!pi || !pnext || !eta || !dist || !st || !chain) { perror("malloc"); exit(75); }
  for (uint32_t lu = 0; lu < sn; lu++) {
    uint32_t u = nodes[lu];
    uint64_t be = UINT64_MAX;
    for (uint64_t ei = head[u]; ei < head[u + 1]; ei++) {
      if (lmap[E[ei].to] < 0) continue;
      if (be == UINT64_MAX || E[ei].w_c > E[be].w_c || (E[ei].w_c == E[be].w_c && wg_ec(&E[ei], use_cost) > wg_ec(&E[be], use_cost))) be = ei;
    }
    pi[lu] = be;
  }
  for (int iter = 0; iter < 64; iter++) {
    for (uint32_t lu = 0; lu < sn; lu++) { pnext[lu] = (uint32_t)lmap[E[pi[lu]].to]; st[lu] = 0; }
    for (uint32_t s = 0; s < sn; s++) {
      if (st[s]) continue;
      size_t cl = 0;
      uint32_t cur = s;
      while (!st[cur]) { st[cur] = 1; chain[cl++] = cur; cur = pnext[cur]; }
      if (st[cur] == 1) {
        size_t pos = cl;
        while (pos > 0 && chain[pos - 1] != cur) pos--;
        size_t cs = pos - 1;
        int64_t sw = 0, sc = 0;
        for (size_t i = cs; i < cl; i++) {
          const wedge_t *e = &E[pi[chain[i]]];
          sw += e->w_c;
          sc += wg_ec(e, use_cost);
        }
        double ec = sc > 0 ? (double)sw / (double)sc : -1e300;
        if (sc > 0 && (__int128)sw * (__int128)best_den > (__int128)best_num * (__int128)sc) {
          size_t nlen = cl - cs;
          wedge_t *nc = malloc(nlen * sizeof(wedge_t));
          if (!nc) { perror("malloc"); exit(75); }
          for (size_t i = 0; i < nlen; i++) nc[i] = E[pi[chain[cs + i]]];
          free(best_cyc);
          best_cyc = nc;
          best_len = nlen;
          best_num = sw;
          best_den = sc;
        }
        eta[cur] = ec;
        dist[cur] = 0.0;
        st[cur] = 2;
        for (size_t i = cl; i-- > cs + 1;) {
          uint32_t u = chain[i];
          const wedge_t *e = &E[pi[u]];
          eta[u] = ec;
          dist[u] = ((double)e->w_c - ec * (double)wg_ec(e, use_cost)) + dist[pnext[u]];
          st[u] = 2;
        }
        for (size_t i = cs; i-- > 0;) {
          uint32_t u = chain[i];
          const wedge_t *e = &E[pi[u]];
          eta[u] = ec;
          dist[u] = ((double)e->w_c - ec * (double)wg_ec(e, use_cost)) + dist[pnext[u]];
          st[u] = 2;
        }
      } else {
        double ec = eta[cur];
        for (size_t i = cl; i-- > 0;) {
          uint32_t u = chain[i];
          const wedge_t *e = &E[pi[u]];
          eta[u] = ec;
          dist[u] = ((double)e->w_c - ec * (double)wg_ec(e, use_cost)) + dist[pnext[u]];
          st[u] = 2;
        }
      }
    }
    int imp = 0;
    for (uint32_t lu = 0; lu < sn; lu++) {
      uint32_t u = nodes[lu];
      double eu = eta[lu], du = dist[lu];
      double best_e = eu, best_d = du;
      uint64_t best_pi = pi[lu];
      double eps = 1e-12 * (1.0 + (eu < 0 ? -eu : eu) + (du < 0 ? -du : du));
      for (uint64_t ei = head[u]; ei < head[u + 1]; ei++) {
        int32_t lv = lmap[E[ei].to];
        if (lv < 0) continue;
        double ev = eta[lv];
        if (ev > best_e + eps) {
          best_e = ev;
          best_d = ((double)E[ei].w_c - ev * (double)wg_ec(&E[ei], use_cost)) + dist[lv];
          best_pi = ei;
        } else if (ev >= best_e - eps && ev <= best_e + eps) {
          double nd = ((double)E[ei].w_c - ev * (double)wg_ec(&E[ei], use_cost)) + dist[lv];
          if (nd > best_d + eps) {
            best_d = nd;
            best_pi = ei;
          }
        }
      }
      if (best_pi != pi[lu]) { pi[lu] = best_pi; imp = 1; }
    }
    if (!imp) break;
  }
  free(pi); free(pnext); free(eta); free(dist); free(st); free(chain);

  for (;;) {
    wedge_t *cy = NULL;
    size_t cl = 0;
    if (!wg_scc_pos_cycle(sn, nodes, head, E, NULL, lmap, 1, best_num, best_den, use_cost, 0, &cy, &cl)) break;
    int64_t sw = 0, sc = 0;
    for (size_t i = 0; i < cl; i++) { sw += cy[i].w_c; sc += wg_ec(&cy[i], use_cost); }
    if (sc <= 0 || (__int128)sw * (__int128)best_den <= (__int128)best_num * (__int128)sc) { free(cy); break; }
    free(best_cyc);
    best_cyc = cy;
    best_len = cl;
    best_num = sw;
    best_den = sc;
  }

  wg_rotate_cycle(best_cyc, best_len);
  *out_num = best_num;
  *out_den = best_den;
  *out_cyc = best_cyc;
  *out_len = best_len;
  return 1;
}

static void wg_run_burst(uint32_t N, const uint64_t *head, const wedge_t *E) {
  int K = wg_burst_k;
  int64_t *prev = calloc(N, sizeof(int64_t));
  int64_t *cur = malloc((size_t)N * sizeof(int64_t));
  uint32_t *st_prev = malloc((size_t)N * sizeof(uint32_t));
  uint32_t *st_cur = malloc((size_t)N * sizeof(uint32_t));
  uint64_t *pe = malloc((size_t)K * (size_t)N * sizeof(uint64_t));
  if (!prev || !cur || !st_prev || !st_cur || !pe) { perror("malloc"); exit(75); }
  for (uint32_t i = 0; i < N; i++) st_prev[i] = i;
  for (int s = 0; s < K; s++) {
    for (uint32_t i = 0; i < N; i++) { cur[i] = INT64_MIN; st_cur[i] = UINT32_MAX; pe[(size_t)s * N + i] = UINT64_MAX; }
    for (uint32_t u = 0; u < N; u++) {
      if (parent[u] == HOLE || prev[u] == INT64_MIN) continue;
      int64_t pu = prev[u];
      uint32_t su = st_prev[u];
      for (uint64_t ei = head[u]; ei < head[u + 1]; ei++) {
        uint32_t v = E[ei].to;
        int64_t cand = pu + (int64_t)E[ei].w_b;
        if (cand > cur[v] || (cand == cur[v] && su < st_cur[v])) {
          cur[v] = cand;
          st_cur[v] = su;
          pe[(size_t)s * N + v] = ei;
        }
      }
    }
    int64_t *tp = prev; prev = cur; cur = tp;
    uint32_t *ts = st_prev; st_prev = st_cur; st_cur = ts;
  }
  uint32_t best_v = UINT32_MAX;
  int64_t best_val = INT64_MIN;
  uint32_t best_st = UINT32_MAX;
  for (uint32_t v = 0; v < N; v++) {
    if (prev[v] == INT64_MIN) continue;
    if (best_v == UINT32_MAX || prev[v] > best_val || (prev[v] == best_val && st_prev[v] < best_st)) {
      best_v = v; best_val = prev[v]; best_st = st_prev[v];
    }
  }
  if (best_v != UINT32_MAX) {
    wg_b_has = 1;
    wg_b_val = best_val;
    wg_b_steps = malloc((size_t)K * sizeof(wedge_t));
    if (!wg_b_steps) { perror("malloc"); exit(75); }
    uint32_t v = best_v;
    for (int s = K - 1; s >= 0; s--) {
      uint64_t ei = pe[(size_t)s * N + v];
      wg_b_steps[s] = E[ei];
      v = E[ei].from;
    }
    wg_b_start = v;
    if (wg_burst_has_lim && wg_b_val > wg_burst_lim) wg_b_exc = 1;
  }
  free(prev); free(cur); free(st_prev); free(st_cur); free(pe);
}

static void wg_run_cycle(uint32_t N, uint64_t M, const uint64_t *head, const wedge_t *E) {
  int use_cost = wg_cycle_cost_m >= 0;
  uint8_t *node_ok = malloc(N);
  uint32_t *comp = malloc((size_t)N * sizeof(uint32_t));
  uint32_t *comp_sz = calloc(N, sizeof(uint32_t));
  int32_t *lmap = malloc((size_t)N * sizeof(int32_t));
  uint32_t *c_off = malloc((size_t)(N + 1) * sizeof(uint32_t));
  uint32_t *c_nodes = malloc((size_t)N * sizeof(uint32_t));
  if (!node_ok || !comp || !comp_sz || !lmap || !c_off || !c_nodes) { perror("malloc"); exit(75); }
  for (uint32_t i = 0; i < N; i++) { node_ok[i] = parent[i] != HOLE; lmap[i] = -1; }

  if (use_cost) {
    uint8_t *e0 = calloc(M ? M : 1, 1);
    if (!e0) { perror("calloc"); exit(75); }
    for (uint64_t ei = 0; ei < M; ei++) if (E[ei].w_cost == 0) e0[ei] = 1;
    uint32_t nc0 = 0;
    wg_tarjan(N, head, E, node_ok, e0, comp, comp_sz, &nc0);
    c_off[0] = 0;
    for (uint32_t c = 0; c < nc0; c++) c_off[c + 1] = c_off[c] + comp_sz[c];
    uint32_t *cur = calloc(nc0 ? nc0 : 1, sizeof(uint32_t));
    if (!cur) { perror("calloc"); exit(75); }
    for (uint32_t u = 0; u < N; u++) if (comp[u] != UINT32_MAX) c_nodes[c_off[comp[u]] + cur[comp[u]]++] = u;
    free(cur);
    for (uint32_t c = 0; c < nc0; c++) {
      uint32_t sn = comp_sz[c];
      const uint32_t *ns = c_nodes + c_off[c];
      int has_sl = 0;
      if (sn == 1) {
        uint32_t u = ns[0];
        for (uint64_t ei = head[u]; ei < head[u + 1]; ei++) if (e0[ei] && E[ei].to == u) { has_sl = 1; break; }
      }
      if (sn <= 1 && !has_sl) continue;
      for (uint32_t i = 0; i < sn; i++) lmap[ns[i]] = (int32_t)i;
      wedge_t *cy = NULL;
      size_t cl = 0;
      if (wg_scc_pos_cycle(sn, ns, head, E, e0, lmap, 0, 0, 1, 1, 0, &cy, &cl)) {
        wg_rotate_cycle(cy, cl);
        int64_t sw = 0;
        for (size_t i = 0; i < cl; i++) sw += cy[i].w_c;
        if (!wg_c_unb || sw > wg_c_num || (sw == wg_c_num && cy[0].from < wg_c_start)) {
          free(wg_c_steps);
          wg_c_has = 1;
          wg_c_unb = 1;
          wg_c_num = sw;
          wg_c_den = 0;
          wg_c_steps = cy;
          wg_c_len = cl;
          wg_c_start = cy[0].from;
        } else {
          free(cy);
        }
      }
      for (uint32_t i = 0; i < sn; i++) lmap[ns[i]] = -1;
    }
    free(e0);
    if (wg_c_unb) {
      if (wg_cycle_has_lim) wg_c_exc = 1;
      free(node_ok); free(comp); free(comp_sz); free(lmap); free(c_off); free(c_nodes);
      return;
    }
  }

  uint32_t nc = 0;
  wg_tarjan(N, head, E, node_ok, NULL, comp, comp_sz, &nc);
  c_off[0] = 0;
  for (uint32_t c = 0; c < nc; c++) c_off[c + 1] = c_off[c] + comp_sz[c];
  uint32_t *cur = calloc(nc ? nc : 1, sizeof(uint32_t));
  if (!cur) { perror("calloc"); exit(75); }
  for (uint32_t u = 0; u < N; u++) if (comp[u] != UINT32_MAX) c_nodes[c_off[comp[u]] + cur[comp[u]]++] = u;
  free(cur);
  for (uint32_t c = 0; c < nc; c++) {
    uint32_t sn = comp_sz[c];
    const uint32_t *ns = c_nodes + c_off[c];
    int has_sl = 0;
    if (sn == 1) {
      uint32_t u = ns[0];
      for (uint64_t ei = head[u]; ei < head[u + 1]; ei++) if (E[ei].to == u) { has_sl = 1; break; }
    }
    if (sn <= 1 && !has_sl) continue;
    for (uint32_t i = 0; i < sn; i++) lmap[ns[i]] = (int32_t)i;
    int64_t num = 0, den = 1;
    wedge_t *cy = NULL;
    size_t cl = 0;
    if (wg_scc_max_ratio(sn, ns, head, E, lmap, use_cost, &num, &den, &cy, &cl)) {
      int take = !wg_c_has;
      if (!take) {
        __int128 lhs = (__int128)num * (__int128)wg_c_den;
        __int128 rhs = (__int128)wg_c_num * (__int128)den;
        if (lhs > rhs || (lhs == rhs && cy[0].from < wg_c_start)) take = 1;
      }
      if (take) {
        free(wg_c_steps);
        wg_c_has = 1;
        wg_c_num = num;
        wg_c_den = den;
        wg_c_steps = cy;
        wg_c_len = cl;
        wg_c_start = cy[0].from;
      } else {
        free(cy);
      }
    }
    for (uint32_t i = 0; i < sn; i++) lmap[ns[i]] = -1;
  }
  if (wg_c_has && wg_cycle_has_lim && (double)wg_c_num / (double)wg_c_den > wg_cycle_lim + 1e-12) wg_c_exc = 1;
  free(node_ok); free(comp); free(comp_sz); free(lmap); free(c_off); free(c_nodes);
}

static void wg_run_macro(uint32_t N, uint64_t M, const uint64_t *head, const wedge_t *E) {
  uint8_t *eint = calloc(M ? M : 1, 1);
  uint8_t *reach = calloc(N, 1);
  uint64_t *pe_reach = malloc((size_t)N * sizeof(uint64_t));
  uint32_t *q = malloc((size_t)N * sizeof(uint32_t));
  if (!eint || !reach || !pe_reach || !q) { perror("malloc"); exit(75); }
  for (uint32_t i = 0; i < N; i++) pe_reach[i] = UINT64_MAX;
  uint32_t qh = 0, qt = 0;
  for (uint64_t ei = 0; ei < M; ei++) {
    if (wg_ext_act[E[ei].act_id]) {
      uint32_t v = E[ei].to;
      if (!reach[v]) { reach[v] = 1; pe_reach[v] = ei; q[qt++] = v; }
    } else {
      eint[ei] = 1;
    }
  }
  while (qh < qt) {
    uint32_t u = q[qh++];
    for (uint64_t ei = head[u]; ei < head[u + 1]; ei++) {
      if (!eint[ei]) continue;
      uint32_t v = E[ei].to;
      if (!reach[v]) { reach[v] = 1; pe_reach[v] = ei; q[qt++] = v; }
    }
  }
  uint32_t *comp = malloc((size_t)N * sizeof(uint32_t));
  uint32_t *comp_sz = calloc(N, sizeof(uint32_t));
  int32_t *lmap = malloc((size_t)N * sizeof(int32_t));
  uint32_t *c_off = malloc((size_t)(N + 1) * sizeof(uint32_t));
  uint32_t *c_nodes = malloc((size_t)N * sizeof(uint32_t));
  if (!comp || !comp_sz || !lmap || !c_off || !c_nodes) { perror("malloc"); exit(75); }
  for (uint32_t i = 0; i < N; i++) lmap[i] = -1;
  uint32_t nc = 0;
  wg_tarjan(N, head, E, reach, eint, comp, comp_sz, &nc);
  c_off[0] = 0;
  for (uint32_t c = 0; c < nc; c++) c_off[c + 1] = c_off[c] + comp_sz[c];
  uint32_t *cur = calloc(nc ? nc : 1, sizeof(uint32_t));
  if (!cur) { perror("calloc"); exit(75); }
  for (uint32_t u = 0; u < N; u++) if (comp[u] != UINT32_MAX) c_nodes[c_off[comp[u]] + cur[comp[u]]++] = u;
  free(cur);

  for (uint32_t c = 0; c < nc; c++) {
    uint32_t sn = comp_sz[c];
    const uint32_t *ns = c_nodes + c_off[c];
    int has_sl = 0;
    if (sn == 1) {
      uint32_t u = ns[0];
      for (uint64_t ei = head[u]; ei < head[u + 1]; ei++) if (eint[ei] && E[ei].to == u) { has_sl = 1; break; }
    }
    if (sn <= 1 && !has_sl) continue;
    for (uint32_t i = 0; i < sn; i++) lmap[ns[i]] = (int32_t)i;
    wedge_t *cy = NULL;
    size_t cl = 0;
    if (wg_scc_pos_cycle(sn, ns, head, E, eint, lmap, 0, 0, 1, 0, 1, &cy, &cl)) {
      wg_rotate_cycle(cy, cl);
      int64_t sw = 0;
      for (size_t i = 0; i < cl; i++) sw += cy[i].w_m;
      wedge_t *rev = malloc((size_t)(N + 1) * sizeof(wedge_t));
      if (!rev) { perror("malloc"); exit(75); }
      size_t plen = 0;
      uint32_t x = cy[0].from;
      while (pe_reach[x] != UINT64_MAX && !wg_ext_act[E[pe_reach[x]].act_id]) {
        uint64_t ei = pe_reach[x];
        rev[plen++] = E[ei];
        x = E[ei].from;
      }
      uint64_t ext_e = pe_reach[x];
      rev[plen++] = E[ext_e];
      size_t tot_len = plen + cl;
      wedge_t *steps = malloc(tot_len * sizeof(wedge_t));
      if (!steps) { perror("malloc"); exit(75); }
      for (size_t i = 0; i < plen; i++) steps[i] = rev[plen - 1 - i];
      for (size_t i = 0; i < cl; i++) steps[plen + i] = cy[i];
      free(rev); free(cy);
      free(wg_m_steps);
      wg_m_has = 1;
      wg_m_unb = 1;
      wg_m_val = sw;
      wg_m_start = steps[0].from;
      wg_m_steps = steps;
      wg_m_len = tot_len;
      wg_m_has_cyc = 1;
      wg_m_cyc_start = plen;
      if (wg_macro_has_lim) wg_m_exc = 1;
      for (uint32_t i = 0; i < sn; i++) lmap[ns[i]] = -1;
      free(eint); free(reach); free(pe_reach); free(q); free(comp); free(comp_sz); free(lmap); free(c_off); free(c_nodes);
      return;
    }
    for (uint32_t i = 0; i < sn; i++) lmap[ns[i]] = -1;
  }

  int64_t *ibest = calloc(N, sizeof(int64_t));
  uint64_t *inext = malloc((size_t)N * sizeof(uint64_t));
  if (!ibest || !inext) { perror("malloc"); exit(75); }
  for (uint32_t i = 0; i < N; i++) inext[i] = UINT64_MAX;
  for (uint32_t c = 0; c < nc; c++) {
    uint32_t sn = comp_sz[c];
    const uint32_t *ns = c_nodes + c_off[c];
    for (uint32_t i = 0; i < sn; i++) {
      uint32_t u = ns[i];
      for (uint64_t ei = head[u]; ei < head[u + 1]; ei++) {
        if (!eint[ei]) continue;
        uint32_t v = E[ei].to;
        if (comp[v] == c) continue;
        int64_t cand = (int64_t)E[ei].w_m + ibest[v];
        if (cand > ibest[u]) { ibest[u] = cand; inext[u] = ei; }
      }
    }
    if (sn > 1) {
      for (uint32_t r = 0; r < sn - 1; r++) {
        int chg = 0;
        for (uint32_t i = 0; i < sn; i++) {
          uint32_t u = ns[i];
          for (uint64_t ei = head[u]; ei < head[u + 1]; ei++) {
            if (!eint[ei]) continue;
            uint32_t v = E[ei].to;
            if (comp[v] != c) continue;
            int64_t cand = (int64_t)E[ei].w_m + ibest[v];
            if (cand > ibest[u]) { ibest[u] = cand; inext[u] = ei; chg = 1; }
          }
        }
        if (!chg) break;
      }
    }
  }

  uint64_t best_ext = UINT64_MAX;
  int64_t best_tot = INT64_MIN;
  for (uint64_t ei = 0; ei < M; ei++) {
    if (!wg_ext_act[E[ei].act_id]) continue;
    int64_t tot = (int64_t)E[ei].w_m + ibest[E[ei].to];
    if (best_ext == UINT64_MAX || tot > best_tot || (tot == best_tot && E[ei].from < E[best_ext].from)) {
      best_ext = ei;
      best_tot = tot;
    }
  }
  if (best_ext != UINT64_MAX) {
    size_t cap = 16, len = 0;
    wedge_t *steps = malloc(cap * sizeof(wedge_t));
    if (!steps) { perror("malloc"); exit(75); }
    steps[len++] = E[best_ext];
    uint32_t v = E[best_ext].to;
    while (inext[v] != UINT64_MAX && len <= N) {
      if (len == cap) { cap *= 2; steps = realloc(steps, cap * sizeof(wedge_t)); if (!steps) { perror("realloc"); exit(75); } }
      uint64_t ei = inext[v];
      steps[len++] = E[ei];
      v = E[ei].to;
    }
    wg_m_has = 1;
    wg_m_val = best_tot;
    wg_m_start = E[best_ext].from;
    wg_m_steps = steps;
    wg_m_len = len;
    if (wg_macro_has_lim && wg_m_val > wg_macro_lim) wg_m_exc = 1;
  }
  free(ibest); free(inext); free(eint); free(reach); free(pe_reach); free(q); free(comp); free(comp_sz); free(lmap); free(c_off); free(c_nodes);
}

static void wgraph_analyze(void) {
  uint32_t N = (uint32_t)atomic_load(&nalloc);
  uint64_t M = 0;
  for (int t = 0; t < NT; t++) M += welogs[t].n;
  if (!N || !M) return;
  uint64_t *head = calloc((size_t)N + 1, sizeof(uint64_t));
  wedge_t *E = malloc((size_t)M * sizeof(wedge_t));
  if (!head || !E) { perror("malloc"); exit(75); }
  for (int t = 0; t < NT; t++) {
    for (uint64_t i = 0; i < welogs[t].n; i++) head[welogs[t].p[i].from + 1]++;
  }
  for (uint32_t i = 0; i < N; i++) head[i + 1] += head[i];
  uint64_t *cur = malloc((size_t)N * sizeof(uint64_t));
  if (!cur) { perror("malloc"); exit(75); }
  memcpy(cur, head, (size_t)N * sizeof(uint64_t));
  for (int t = 0; t < NT; t++) {
    for (uint64_t i = 0; i < welogs[t].n; i++) {
      wedge_t e = welogs[t].p[i];
      E[cur[e.from]++] = e;
    }
    free(welogs[t].p);
    welogs[t].p = NULL;
    welogs[t].n = welogs[t].cap = 0;
  }
  free(cur);
  if (wg_burst_k > 0) wg_run_burst(N, head, E);
  if (wg_cycle_on) wg_run_cycle(N, M, head, E);
  if (wg_macro_on) wg_run_macro(N, M, head, E);
  free(head);
  free(E);
  if (wg_b_exc && !budget_violated) {
    budget_violated = 1;
    snprintf(budget_msg, sizeof budget_msg, "Budget Burst(%s,%d) exceeded: %lld > %lld",
             tl_spec.amaxnames[wg_burst_m], wg_burst_k, (long long)wg_b_val, (long long)wg_burst_lim);
  }
  if (wg_c_exc && !budget_violated) {
    budget_violated = 1;
    if (wg_c_unb) {
      snprintf(budget_msg, sizeof budget_msg, "Budget Cycle(%s/%s) exceeded: UNBOUNDED > %.6g",
               tl_spec.amaxnames[wg_cycle_m], tl_spec.amaxnames[wg_cycle_cost_m], wg_cycle_lim);
    } else if (wg_cycle_cost_m >= 0) {
      snprintf(budget_msg, sizeof budget_msg, "Budget Cycle(%s/%s) exceeded: %.6f > %.6g",
               tl_spec.amaxnames[wg_cycle_m], tl_spec.amaxnames[wg_cycle_cost_m], (double)wg_c_num / (double)wg_c_den, wg_cycle_lim);
    } else {
      snprintf(budget_msg, sizeof budget_msg, "Budget Cycle(%s) exceeded: %.6f > %.6g",
               tl_spec.amaxnames[wg_cycle_m], (double)wg_c_num / (double)wg_c_den, wg_cycle_lim);
    }
  }
  if (wg_m_exc && !budget_violated) {
    budget_violated = 1;
    if (wg_m_unb) {
      snprintf(budget_msg, sizeof budget_msg, "Budget Macro(%s) exceeded: UNBOUNDED > %lld",
               tl_spec.amaxnames[wg_macro_m], (long long)wg_macro_lim);
    } else {
      snprintf(budget_msg, sizeof budget_msg, "Budget Macro(%s) exceeded: %lld > %lld",
               tl_spec.amaxnames[wg_macro_m], (long long)wg_m_val, (long long)wg_macro_lim);
    }
  }
}

static void wg_print_chain(uint32_t start_u, const wedge_t *steps, size_t nsteps, int kind, int show_cost, int cyc_at) {
  uint64_t len = 0;
  for (int64_t i = (int64_t)start_u; i >= 0; i = parent[i] == 0xFFFFFFFFu ? -1 : (int64_t)parent[i]) len++;
  int64_t *chain = malloc(sizeof(int64_t) * (len + 1));
  if (!chain) { perror("malloc"); exit(75); }
  uint64_t c = 0;
  for (int64_t i = (int64_t)start_u; i >= 0; i = parent[i] == 0xFFFFFFFFu ? -1 : (int64_t)parent[i]) chain[c++] = i;
  int k = 1;
  for (uint64_t i = c; i-- > 0;) { print_packed(k, states + (uint64_t)chain[i] * NW, k == 1); k++; }
  free(chain);
  for (size_t i = 0; i < nsteps; i++) {
    if (cyc_at >= 0 && (size_t)cyc_at == i) printf("Cycle starts at State %d:\n", k - 1);
    V s[NS ? NS : 1], b[NV ? NV : 1];
    unpack(states + (uint64_t)steps[i].to * NW, s);
    if (tl_spec.boxall) tl_spec.boxall(s, b);
    else if (NV > 0) memcpy(b, s, (size_t)NV * sizeof(V));
    int64_t w = kind == 0 ? steps[i].w_b : kind == 1 ? steps[i].w_c : steps[i].w_m;
    char lbl[128];
    if (show_cost) snprintf(lbl, sizeof lbl, "%s w=%lld c=%d", amx_act_name(steps[i].act_id), (long long)w, steps[i].w_cost);
    else snprintf(lbl, sizeof lbl, "%s w=%lld", amx_act_name(steps[i].act_id), (long long)w);
    print_vars_act(k, b, 0, lbl);
    k++;
  }
}

static void wg_json_chain(FILE *f, uint32_t start_u, const wedge_t *steps, size_t nsteps, int *prefix_len_out) {
  uint64_t len = 0;
  for (int64_t i = (int64_t)start_u; i >= 0; i = parent[i] == 0xFFFFFFFFu ? -1 : (int64_t)parent[i]) len++;
  int64_t *chain = malloc(sizeof(int64_t) * (len + 1));
  if (!chain) { perror("malloc"); exit(75); }
  uint64_t c = 0;
  for (int64_t i = (int64_t)start_u; i >= 0; i = parent[i] == 0xFFFFFFFFu ? -1 : (int64_t)parent[i]) chain[c++] = i;
  if (prefix_len_out) *prefix_len_out = (int)c;
  fputc('[', f);
  int k = 1;
  for (uint64_t i = c; i-- > 0;) {
    if (k > 1) fputc(',', f);
    json_packed_obj(f, k, states + (uint64_t)chain[i] * NW, k == 1 ? "Initial predicate" : NULL);
    k++;
  }
  free(chain);
  for (size_t i = 0; i < nsteps; i++) {
    fputc(',', f);
    json_packed_obj(f, k, states + (uint64_t)steps[i].to * NW, amx_act_name(steps[i].act_id));
    k++;
  }
  fputc(']', f);
}

static void wgraph_print(void) {
  if (wg_burst_k > 0 && wg_b_has) {
    printf("Burst max (k=%d) of %s: %lld\n", wg_burst_k, tl_spec.amaxnames[wg_burst_m], (long long)wg_b_val);
    wg_print_chain(wg_b_start, wg_b_steps, (size_t)wg_burst_k, 0, 0, -1);
  }
  if (wg_cycle_on && wg_c_has) {
    if (wg_c_unb) {
      printf("Max cycle ratio of %s/%s: UNBOUNDED (zero-cost positive cycle, work=%lld, len=%zu)\n",
             tl_spec.amaxnames[wg_cycle_m], tl_spec.amaxnames[wg_cycle_cost_m], (long long)wg_c_num, wg_c_len);
    } else if (wg_cycle_cost_m >= 0) {
      printf("Max cycle ratio of %s/%s: %lld/%lld (%.6f)\n",
             tl_spec.amaxnames[wg_cycle_m], tl_spec.amaxnames[wg_cycle_cost_m],
             (long long)wg_c_num, (long long)wg_c_den, (double)wg_c_num / (double)wg_c_den);
    } else {
      printf("Max cycle mean of %s: %lld/%lld (%.6f)\n",
             tl_spec.amaxnames[wg_cycle_m], (long long)wg_c_num, (long long)wg_c_den, (double)wg_c_num / (double)wg_c_den);
    }
    wg_print_chain(wg_c_start, wg_c_steps, wg_c_len, 1, wg_cycle_cost_m >= 0, 0);
  }
  if (wg_macro_on && wg_m_has) {
    if (wg_m_unb) {
      printf("Macro-step max of %s: UNBOUNDED (positive internal loop, work=%lld, len=%zu)\n",
             tl_spec.amaxnames[wg_macro_m], (long long)wg_m_val, wg_m_len - wg_m_cyc_start);
    } else {
      printf("Macro-step max of %s: %lld (trigger %s, %zu internal steps)\n",
             tl_spec.amaxnames[wg_macro_m], (long long)wg_m_val, amx_act_name(wg_m_steps[0].act_id), wg_m_len > 0 ? wg_m_len - 1 : 0);
    }
    wg_print_chain(wg_m_start, wg_m_steps, wg_m_len, 2, 0, wg_m_has_cyc ? (int)wg_m_cyc_start : -1);
  }
}

static void wgraph_write_json(FILE *f) {
  fputs(",\"graph\":{", f);
  int gf = 0;
  if (wg_burst_k > 0) {
    if (gf++) fputc(',', f);
    fputs("\"burst\":{\"metric\":", f);
    json_str(f, tl_spec.amaxnames[wg_burst_m]);
    fprintf(f, ",\"k\":%d,\"has_value\":%s", wg_burst_k, wg_b_has ? "true" : "false");
    if (wg_burst_has_lim) fprintf(f, ",\"limit\":%lld", (long long)wg_burst_lim);
    else fputs(",\"limit\":null", f);
    fprintf(f, ",\"exceeded\":%s", wg_b_exc ? "true" : "false");
    if (wg_b_has) {
      fprintf(f, ",\"max\":%lld,\"steps\":[", (long long)wg_b_val);
      for (int i = 0; i < wg_burst_k; i++) {
        if (i) fputc(',', f);
        fputs("{\"action\":", f); json_str(f, amx_act_name(wg_b_steps[i].act_id));
        fprintf(f, ",\"weight\":%d}", wg_b_steps[i].w_b);
      }
      int pl = 0;
      fputs("],\"trace\":", f);
      wg_json_chain(f, wg_b_start, wg_b_steps, (size_t)wg_burst_k, &pl);
      fprintf(f, ",\"prefix_len\":%d}", pl);
    } else {
      fputs(",\"max\":null,\"steps\":[],\"trace\":[]}", f);
    }
  }
  if (wg_cycle_on) {
    if (gf++) fputc(',', f);
    fputs("\"cycle\":{\"metric\":", f);
    json_str(f, tl_spec.amaxnames[wg_cycle_m]);
    fputs(",\"cost_metric\":", f);
    if (wg_cycle_cost_m >= 0) json_str(f, tl_spec.amaxnames[wg_cycle_cost_m]);
    else fputs("null", f);
    fprintf(f, ",\"has_cycle\":%s,\"unbounded\":%s", wg_c_has ? "true" : "false", wg_c_unb ? "true" : "false");
    if (wg_cycle_has_lim) fprintf(f, ",\"limit\":%.6f", wg_cycle_lim);
    else fputs(",\"limit\":null", f);
    fprintf(f, ",\"exceeded\":%s", wg_c_exc ? "true" : "false");
    if (wg_c_has) {
      fprintf(f, ",\"num\":%lld,\"den\":%lld", (long long)wg_c_num, (long long)wg_c_den);
      if (wg_c_unb) fputs(",\"ratio\":null", f);
      else fprintf(f, ",\"ratio\":%.6f", (double)wg_c_num / (double)wg_c_den);
      fputs(",\"cycle_steps\":[", f);
      for (size_t i = 0; i < wg_c_len; i++) {
        if (i) fputc(',', f);
        fputs("{\"action\":", f); json_str(f, amx_act_name(wg_c_steps[i].act_id));
        fprintf(f, ",\"weight\":%d,\"cost\":%d}", wg_c_steps[i].w_c, wg_cycle_cost_m >= 0 ? wg_c_steps[i].w_cost : 1);
      }
      int pl = 0;
      fputs("],\"trace\":", f);
      wg_json_chain(f, wg_c_start, wg_c_steps, wg_c_len, &pl);
      fprintf(f, ",\"cycle_start_state\":%d}", pl);
    } else {
      fputs(",\"num\":null,\"den\":null,\"ratio\":null,\"cycle_steps\":[],\"trace\":[]}", f);
    }
  }
  if (wg_macro_on) {
    if (gf++) fputc(',', f);
    fputs("\"macro\":{\"metric\":", f);
    json_str(f, tl_spec.amaxnames[wg_macro_m]);
    fputs(",\"external_actions\":[", f);
    int ef = 0;
    for (int a = 0; a < wg_nact; a++) if (wg_ext_act[a]) { if (ef++) fputc(',', f); json_str(f, amx_act_name(a)); }
    fprintf(f, "],\"has_value\":%s,\"unbounded\":%s", wg_m_has ? "true" : "false", wg_m_unb ? "true" : "false");
    if (wg_macro_has_lim) fprintf(f, ",\"limit\":%lld", (long long)wg_macro_lim);
    else fputs(",\"limit\":null", f);
    fprintf(f, ",\"exceeded\":%s", wg_m_exc ? "true" : "false");
    if (wg_m_has) {
      fprintf(f, ",\"max\":%lld,\"trigger_action\":", (long long)wg_m_val);
      json_str(f, amx_act_name(wg_m_steps[0].act_id));
      fprintf(f, ",\"internal_steps\":%zu,\"steps\":[", wg_m_unb ? (wg_m_len - wg_m_cyc_start) : (wg_m_len > 0 ? wg_m_len - 1 : 0));
      for (size_t i = 0; i < wg_m_len; i++) {
        if (i) fputc(',', f);
        fputs("{\"action\":", f); json_str(f, amx_act_name(wg_m_steps[i].act_id));
        fprintf(f, ",\"external\":%s,\"weight\":%d}", wg_ext_act[wg_m_steps[i].act_id] ? "true" : "false", wg_m_steps[i].w_m);
      }
      int pl = 0;
      fputs("],\"trace\":", f);
      wg_json_chain(f, wg_m_start, wg_m_steps, wg_m_len, &pl);
      fprintf(f, ",\"prefix_len\":%d}", pl);
    } else {
      fputs(",\"max\":null,\"trigger_action\":null,\"internal_steps\":0,\"steps\":[],\"trace\":[]}", f);
    }
  }
  fputc('}', f);
}

int main(void) {
  signal(SIGPIPE, SIG_IGN);
  clock_gettime(CLOCK_MONOTONIC, &t0);
  setvbuf(stdout, NULL, _IOFBF, 1 << 16);
  const char *e = getenv("TLAC_THREADS");
  NT = e && atoi(e) > 0 ? atoi(e) : (int)sysconf(_SC_NPROCESSORS_ONLN);
  if (NT < 1) NT = 1;
  tstat = aligned_alloc(64, (size_t)NT * sizeof(tstat_t));
  memset(tstat, 0, (size_t)NT * sizeof(tstat_t));
#ifdef TLAC_STATS
  act_stats_init(NT);
#endif
  tl_rt_init();
  {
    struct sigaction sa;
    memset(&sa, 0, sizeof sa);
    sa.sa_sigaction = on_segv;
    sa.sa_flags = SA_SIGINFO | SA_ONSTACK;
    sigaction(SIGSEGV, &sa, NULL);
    stack_guard();
  }
  oracle_start();
#ifdef TLAC_DUMP_DOT
  dot_open();
#endif
  states = reserve((size_t)1 << 39);
  parent = reserve((size_t)1 << 34);
  if (tl_spec.view) views = reserve((size_t)1 << 34);
  tl_error_hook = on_error;
  tl_flush_hook = on_fail;
#ifdef TLAC_DUMP_DOT
  BATCH = !LIVE && !dot_fp && !tl_spec.view;
#else
  BATCH = !LIVE && !tl_spec.view;
#endif
  bflush_fn = NW == 2 ? bflush_2 : NW == 4 ? bflush_4 : NW == 3 ? bflush_3 : NW == 1 ? bflush_1 : bflush_g;
  CHUNK_IX = LIVE ? 1 : 64;
  if (LIVE) {
    GSP = tl_spec.glive->nsp;
    GAP = tl_spec.glive->nap;
    SW = (GSP + tl_spec.glive->nstut + 63) / 64;
    if (!SW) SW = 1;
    ES = 1 + (GAP + 31) / 32;
    sbits = reserve((size_t)SW << 35);
    ipend = reserve((size_t)1 << 29);
    eix = reserve((size_t)1 << 35);
    elogs = calloc((size_t)NT, sizeof(elog_t));
  }
  NMAX = tl_spec.nmax;
  NAMAX = tl_spec.namax;
  parse_max_opts();
  wgraph_init();
  if (WGRAPH) {
    BATCH = 0;
    CHUNK_IX = 1;
  }
  const char *dd = getenv("TLAC_DISK");
  if (dd && *dd) {
#ifdef TLAC_DUMP_DOT
    if (dot_fp) { printf("TLAC_DISK refused: TLAC_DUMP_DOT needs the in-memory state table\n"); fflush(stdout); _exit(4); }
#endif
    const char *why = LIVE ? "temporal properties" : WGRAPH ? "weighted graph analysis" : NULL;
    if (why) { printf("TLAC_DISK refused: %s need the in-memory state table\n", why); fflush(stdout); _exit(4); }
    const char *dm = getenv("TLAC_DISK_MEM");
    DMEM = (uint64_t)((dm && *dm ? atof(dm) : 4.0) * 1e9);
    if (DMEM < (1u << 20)) DMEM = 1u << 20;
    ddir = dd;
    close(dtmp());
  }
  if (NMAX) {
    mx = calloc((size_t)NMAX, sizeof(max_t));
    if (!mx) { perror("calloc"); exit(75); }
  }
  if (sigsetjmp(so_jb, 1)) { so_armed = 0; tl_fail_so(); }
  so_armed = 1;
  tl_phase = PH_CONST;
  tl_spec.consts();
  if (tl_spec.typed) {
    untyped_ix = malloc((size_t)(NS ? NS : 1) * sizeof(int));
    if (!untyped_ix) { perror("malloc"); exit(75); }
    for (int i = 0; i < NS; i++) if (!tl_spec.typed[i]) untyped_ix[n_untyped++] = i;
    ALL_TYPED = (n_untyped == 0);
  }
  V s0[2 * NS];
  tl_unassigned(s0, NS);
  tl_phase = PH_INIT;
  tl_spec.init(s0);
  tl_phase = PH_NONE;
  close_chunk();
  ninit = atomic_load(&nalloc);
  printf("Finished computing initial states: %llu distinct states generated.\n", (unsigned long long)distinct());
  if (tl_spec.noact && ninit) tl_oskip = 1, tl_fail(75 | TL_LOCAL, "No next state actions defined to generate successor states from.");
  lvl_lo = 0;
  lvl_hi = ninit;
  lvl_chunk = calc_chunk(lvl_hi - lvl_lo);
  atomic_store(&next_ix, 0);
  pthread_barrier_init(&bar, NULL, (unsigned)NT);
  if (NMAX || NAMAX || ddir || getenv("TLAC_MEMSTATS")) { signal(SIGTERM, on_term); signal(SIGINT, on_term); }
  pthread_t *th = calloc((size_t)NT, sizeof(pthread_t));
  if (ddir) {
    dinit();
    for (int i = 1; i < NT; i++) pthread_create(&th[i], NULL, dworker, (void *)(intptr_t)i);
    dworker((void *)(intptr_t)0);
    for (int i = 1; i < NT; i++) pthread_join(th[i], NULL);
    bfsdone = 1;
    if (NMAX || NAMAX) max_print();
    printf("Model checking completed. No error has been found.\n");
    finish(0);
  }
  for (int i = 1; i < NT; i++) pthread_create(&th[i], NULL, worker, (void *)(intptr_t)i);
  worker((void *)(intptr_t)0);
  for (int i = 1; i < NT; i++) pthread_join(th[i], NULL);
#ifdef TLAC_DUMP_DOT
  dot_close(1);
#endif
  tl_qs();
  in_search = 0;
  bfsdone = 1;
  if (WGRAPH) {
    wgraph_analyze();
    wgraph_print();
  }
  if (NMAX || NAMAX) max_print();
  if (budget_violated) {
    printf("Error: %s\n", budget_msg);
    finish(12);
  }
  if (LIVE) live_check();
  printf("Model checking completed. No error has been found.\n");
  finish(0);
}
