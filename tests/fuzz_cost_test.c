#include "fuzz_rt.h"
#include <assert.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

typedef struct {
  int inject_bug;
  int v_mempool;
  int v_orphans;
  int v_pending;
  uint64_t resets;
  uint64_t steps;
  int64_t last_sum_work;
} harness_ctx_t;

static int on_reset(void *vctx, size_t init_idx) {
  (void)init_idx;
  harness_ctx_t *c = (harness_ctx_t *)vctx;
  c->resets++;
  c->last_sum_work = 0;
  return TLAC_BFS_CB_OK;
}

static int on_cost_step(void *vctx, const char *act_name, size_t step_idx, size_t succ_idx,
                        int64_t model_work, int has_model_work, tlac_step_cost *out) {
  (void)step_idx;
  (void)succ_idx;
  harness_ctx_t *c = (harness_ctx_t *)vctx;
  c->steps++;
  assert(has_model_work == 1);
  assert(model_work > 0);
  tlac_v pv[8];
  int np = tlac_fuzz_prev_vars(pv, 8);
  assert(np >= 5);
  int64_t mp = tlac_v_int(pv[c->v_mempool]);
  int64_t pend = tlac_v_int(pv[c->v_pending]);
  uint64_t work = (uint64_t)model_work * 10u;
  if (c->inject_bug && strcmp(act_name, "ResolveStep") == 0 && mp >= 3 && pend >= 2) {
    work = (uint64_t)(mp * pend * 200);
  }
  out->work = work;
  out->ns = work * 100u;
  out->lock_ns = work * 50u;
  c->last_sum_work += model_work;
  return TLAC_BFS_CB_OK;
}

typedef struct {
  uint64_t resets;
  uint64_t steps;
} par_pay_t;

static size_t par_save(void *vctx, void **buf) {
  harness_ctx_t *c = (harness_ctx_t *)vctx;
  par_pay_t *p = malloc(sizeof(par_pay_t));
  assert(p != NULL);
  p->resets = c->resets;
  p->steps = c->steps;
  *buf = p;
  return sizeof(par_pay_t);
}

static int par_merge(void *vctx, const void *buf, size_t len) {
  harness_ctx_t *c = (harness_ctx_t *)vctx;
  if (len != sizeof(par_pay_t)) return -1;
  par_pay_t p;
  memcpy(&p, buf, sizeof(p));
  c->resets += p.resets;
  c->steps += p.steps;
  return 0;
}

typedef struct {
  int resets;
  int steps;
  int64_t total_work;
  char last_act[64];
} trace_ctx_t;

static int on_tr_reset(void *vctx, size_t init_idx) {
  (void)init_idx;
  trace_ctx_t *t = (trace_ctx_t *)vctx;
  t->resets++;
  return TLAC_BFS_CB_OK;
}

static int on_tr_step(void *vctx, const char *act_name, size_t step_idx, size_t succ_idx) {
  (void)step_idx;
  (void)succ_idx;
  trace_ctx_t *t = (trace_ctx_t *)vctx;
  t->steps++;
  snprintf(t->last_act, sizeof(t->last_act), "%s", act_name ? act_name : "");
  int64_t aw[2] = {0, 0};
  int got = tlac_fuzz_eval_last_amax(aw, 2);
  assert(got >= 1);
  t->total_work += aw[0];
  return TLAC_BFS_CB_OK;
}

int main(int argc, char **argv) {
  assert(argc >= 2);
  const char *json_path = argv[1];
  assert(tlac_fuzz_init_model() == TLAC_OK);
  assert(tlac_fuzz_nmax() == 1);
  assert(strcmp(tlac_fuzz_max_name(0), "PoolSize") == 0);
  assert(tlac_fuzz_namax() == 1);
  assert(strcmp(tlac_fuzz_amax_name(0), "StepWork") == 0);

  tlac_perf_counter pc;
  (void)tlac_perf_open(&pc);
  uint64_t p0 = tlac_perf_read(&pc);
  uint64_t t0 = tlac_mono_ns();
  volatile uint64_t spin = 0;
  for (int i = 0; i < 10000; i++) spin += (uint64_t)i;
  assert(spin > 0);
  uint64_t t1 = tlac_mono_ns();
  uint64_t p1 = tlac_perf_read(&pc);
  assert(t1 >= t0);
  if (pc.has_hw) assert(p1 >= p0);
  tlac_perf_close(&pc);

  assert(tlac_fuzz_reset(0) == TLAC_OK);
  int64_t sm = -1;
  assert(tlac_fuzz_eval_max(&sm, 1) == 1 && sm == 0);
  assert(tlac_fuzz_enumerate_next() == TLAC_OK);
  assert(tlac_fuzz_next_count() > 0);
  int64_t am0 = -1, am1 = -1;
  assert(tlac_fuzz_eval_amax(0, &am0, 1) == 1 && am0 > 0);
  assert(tlac_fuzz_select_next(0) == TLAC_OK);
  assert(tlac_fuzz_eval_last_amax(&am1, 1) == 1 && am1 == am0);

  harness_ctx_t hc;
  memset(&hc, 0, sizeof(hc));
  hc.v_mempool = tlac_fuzz_var_index("mempool");
  hc.v_orphans = tlac_fuzz_var_index("orphans");
  hc.v_pending = tlac_fuzz_var_index("pending");
  assert(hc.v_mempool >= 0 && hc.v_orphans >= 0 && hc.v_pending >= 0);

  tlac_bfs_opts bo = {0, 0, 0, TLAC_BFS_ALL_EDGES, par_save, par_merge};
  tlac_cost_opts co;
  memset(&co, 0, sizeof(co));
  co.amax_idx = 0;
  co.top_k = 3;
  co.oracle_max_ratio = 12.0;
  co.oracle_slack = 5;
  co.fail_on_oracle = 1;
  co.fail_on_budget = 1;
  co.budget_work = 500;

  tlac_bfs_stats bs;
  tlac_cost_report rep;
  int rc = tlac_bfs_replay_cost(&bo, &co, on_reset, on_cost_step, &hc, &bs, &rep);
  assert(rc == TLAC_OK);
  assert(bs.states == 156);
  assert(rep.total_steps > 0);
  assert(rep.oracle_violations == 0);
  assert(rep.budget_violations == 0);
  assert(rep.n_top_work == 3);
  assert(rep.top_work[0].work == 90);
  assert(strcmp(rep.top_work[0].act_name, "RecvInvalidTx") == 0);
  tlac_cost_report_free(&rep);

  memset(&hc, 0, sizeof(hc));
  hc.v_mempool = tlac_fuzz_var_index("mempool");
  hc.v_orphans = tlac_fuzz_var_index("orphans");
  hc.v_pending = tlac_fuzz_var_index("pending");
  hc.inject_bug = 1;
  co.fail_on_oracle = 0;
  co.fail_on_budget = 0;
  tlac_bfs_opts bo1 = {0, 0, 0, TLAC_BFS_ALL_EDGES, NULL, NULL};
  rc = tlac_bfs_replay_cost(&bo1, &co, on_reset, on_cost_step, &hc, &bs, &rep);
  assert(rc == TLAC_OK);
  assert(rep.oracle_violations > 0);
  assert(rep.budget_violations > 0);
  assert(rep.n_top_oracle >= 1);
  assert(strcmp(rep.top_oracle[0].act_name, "ResolveStep") == 0);
  assert(rep.top_oracle[0].work == 1200);

  trace_ctx_t tc;
  memset(&tc, 0, sizeof(tc));
  rc = tlac_cost_replay_sample(&rep.top_oracle[0], on_tr_reset, on_tr_step, &tc);
  assert(rc == TLAC_OK);
  assert(tc.resets == 1);
  assert(tc.steps == (int)rep.top_oracle[0].trace_len);
  assert(strcmp(tc.last_act, "ResolveStep") == 0);
  tlac_cost_report_free(&rep);

  co.fail_on_oracle = 1;
  rc = tlac_bfs_replay_cost(&bo1, &co, on_reset, on_cost_step, &hc, &bs, &rep);
  assert(rc == TLAC_ERR_COST_ORACLE);
  tlac_cost_report_free(&rep);

  co.fail_on_oracle = 0;
  co.fail_on_budget = 1;
  rc = tlac_bfs_replay_cost(&bo1, &co, on_reset, on_cost_step, &hc, &bs, &rep);
  assert(rc == TLAC_ERR_BUDGET);
  tlac_cost_report_free(&rep);

  tlac_trace_replay_stats trs;
  memset(&tc, 0, sizeof(tc));
  rc = tlac_replay_trace_json(json_path, "macro", on_tr_reset, on_tr_step, &tc, &trs);
  assert(rc == TLAC_OK && trs.status == TLAC_OK);
  assert(tc.resets == 1 && tc.steps == 7 && trs.steps == 7);
  assert(strcmp(tc.last_act, "ResolveStep") == 0);

  memset(&tc, 0, sizeof(tc));
  rc = tlac_replay_trace_json(json_path, "action:StepWork@RecvInvalidTx", on_tr_reset, on_tr_step, &tc, &trs);
  assert(rc == TLAC_OK && trs.steps >= 3);
  assert(strcmp(tc.last_act, "RecvInvalidTx") == 0);

  memset(&tc, 0, sizeof(tc));
  rc = tlac_replay_trace_json(json_path, "burst", on_tr_reset, on_tr_step, &tc, &trs);
  assert(rc == TLAC_OK && trs.steps >= 3);
  assert(strcmp(tc.last_act, "RecvInvalidTx") == 0);

  memset(&tc, 0, sizeof(tc));
  rc = tlac_replay_trace_json(json_path, "state:PoolSize", on_tr_reset, on_tr_step, &tc, &trs);
  assert(rc == TLAC_OK && trs.steps == 5);

  printf("FUZZ COST + ORACLE + JSON TRACE REPLAY OK\n");
  return 0;
}
