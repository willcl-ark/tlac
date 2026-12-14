#ifndef TLAC_FUZZ_RT_H
#define TLAC_FUZZ_RT_H
#include <stddef.h>
#include <stdint.h>
#include <stdio.h>

#ifdef __cplusplus
extern "C" {
#endif

typedef uint32_t tlac_v;

enum {
  TLAC_K_BOOL = 0,
  TLAC_K_INT = 1,
  TLAC_K_STR = 2,
  TLAC_K_SET = 3,
  TLAC_K_FCN = 4,
  TLAC_K_LAZY = 5,
  TLAC_K_MV = 6
};

enum {
  TLAC_OK = 0,
  TLAC_ERR_NO_INIT = 1,
  TLAC_ERR_DEADLOCK = 2,
  TLAC_ERR_INV = 3,
  TLAC_ERR_ACT = 4,
  TLAC_ERR_INITPROP = 5,
  TLAC_ERR_RUNTIME = 6,
  TLAC_ERR_RANGE = 7,
  TLAC_ERR_UNSUPPORTED = 8,
  TLAC_ERR_BUDGET = 9,
  TLAC_ERR_COST_ORACLE = 10,
  TLAC_ERR_TRACE = 11
};

typedef struct {
  int status;
  int prop_idx;
  const char *prop_name;
  int fail_code;
} tlac_fuzz_err;

int tlac_fuzz_init_model(void);
void tlac_fuzz_set_abort_on_error(int enable);
const tlac_fuzz_err *tlac_fuzz_last_error(void);

size_t tlac_fuzz_init_count(void);
int tlac_fuzz_reset(uint64_t pick);

int tlac_fuzz_enumerate_next(void);
size_t tlac_fuzz_next_count(void);
int tlac_fuzz_select_next(size_t idx);
int tlac_fuzz_step(uint64_t pick);

uint32_t tlac_fuzz_succ_act_seq(size_t idx);
const char *tlac_fuzz_succ_act_name(size_t idx);
uint32_t tlac_fuzz_last_act_seq(void);
const char *tlac_fuzz_last_act_name(void);

int tlac_fuzz_nvars(void);
const char *tlac_fuzz_var_name(int var_idx);
int tlac_fuzz_var_index(const char *name);

int tlac_fuzz_cur_vars(tlac_v *out, int cap);
int tlac_fuzz_prev_vars(tlac_v *out, int cap);
int tlac_fuzz_succ_vars(size_t succ_idx, tlac_v *out, int cap);
tlac_v tlac_fuzz_cur_var(int var_idx);
tlac_v tlac_fuzz_succ_var(size_t succ_idx, int var_idx);

int tlac_fuzz_nmax(void);
const char *tlac_fuzz_max_name(int idx);
int tlac_fuzz_eval_max(int64_t *out, int cap);
int tlac_fuzz_namax(void);
const char *tlac_fuzz_amax_name(int idx);
int tlac_fuzz_eval_amax(size_t succ_idx, int64_t *out, int cap);
int tlac_fuzz_eval_last_amax(int64_t *out, int cap);

int tlac_v_kind(tlac_v v);
int tlac_v_bool(tlac_v v);
int64_t tlac_v_int(tlac_v v);
const char *tlac_v_str(tlac_v v);
size_t tlac_v_len(tlac_v v);
tlac_v tlac_v_set_elem(tlac_v s, size_t idx);
tlac_v tlac_v_fcn_key(tlac_v f, size_t idx);
tlac_v tlac_v_fcn_val(tlac_v f, size_t idx);
int tlac_v_fcn_get(tlac_v f, tlac_v key, tlac_v *out);
int tlac_v_fcn_get_int(tlac_v f, int64_t key, tlac_v *out);
int tlac_v_rec_get(tlac_v r, const char *field, tlac_v *out);
int tlac_v_eq(tlac_v a, tlac_v b);
size_t tlac_v_format(tlac_v v, char *buf, size_t cap);

uint64_t tlac_fuzz_heap_bytes(void);

enum {
  TLAC_BFS_MIN_EDGE_COVER = 0,
  TLAC_BFS_ALL_EDGES = 1
};

enum {
  TLAC_BFS_CB_OK = 0,
  TLAC_BFS_CB_SKIP = -1,
  TLAC_BFS_CB_STOP = 1
};

typedef size_t (*tlac_bfs_save_fn)(void *ctx, void **buf);
typedef int (*tlac_bfs_merge_fn)(void *ctx, const void *buf, size_t len);

typedef struct {
  size_t max_states;
  size_t max_depth;
  size_t max_edges;
  int cover_all_edges;
  tlac_bfs_save_fn save;
  tlac_bfs_merge_fn merge;
} tlac_bfs_opts;

typedef struct {
  size_t states;
  size_t edges;
  size_t behaviours;
  size_t skipped_behaviours;
  size_t steps;
  size_t max_depth_reached;
  int truncated;
  int status;
} tlac_bfs_stats;

typedef int (*tlac_bfs_reset_fn)(void *ctx, size_t init_idx);
typedef int (*tlac_bfs_step_fn)(void *ctx, const char *act_name, size_t step_idx, size_t succ_idx);

int tlac_bfs_replay(const tlac_bfs_opts *opts, tlac_bfs_reset_fn on_reset,
                    tlac_bfs_step_fn on_step, void *ctx, tlac_bfs_stats *stats);

typedef struct {
  uint64_t hits;
  uint64_t edges;
  uint64_t pairs;
  uint64_t nondet_pairs;
  uint64_t max_branch;
} tlac_act_stat;

int tlac_fuzz_nactions(void);
const char *tlac_fuzz_action_name(int act_idx);
void tlac_fuzz_stats_enable(int enable);
void tlac_fuzz_stats_reset(void);
int tlac_fuzz_stats_get(int act_idx, tlac_act_stat *out);
void tlac_fuzz_stats_report(FILE *f);

typedef struct {
  int fd;
  int has_hw;
} tlac_perf_counter;

int tlac_perf_open(tlac_perf_counter *c);
uint64_t tlac_perf_read(const tlac_perf_counter *c);
uint64_t tlac_mono_ns(void);
void tlac_perf_close(tlac_perf_counter *c);

typedef struct {
  uint64_t work;
  uint64_t ns;
  uint64_t lock_ns;
} tlac_step_cost;

typedef int (*tlac_cost_step_fn)(void *ctx, const char *act_name, size_t step_idx,
                                 size_t succ_idx, int64_t model_work, int has_model_work,
                                 tlac_step_cost *out_cost);

typedef struct {
  int amax_idx;
  size_t top_k;
  uint64_t budget_work;
  uint64_t budget_ns;
  uint64_t budget_lock_ns;
  double oracle_max_ratio;
  uint64_t oracle_slack;
  int fail_on_budget;
  int fail_on_oracle;
} tlac_cost_opts;

typedef struct {
  const char *act_name;
  uint64_t count;
  uint64_t sum_work;
  uint64_t max_work;
  uint64_t max_ns;
  uint64_t max_lock_ns;
  int64_t max_model_work;
  double max_ratio;
  uint64_t oracle_mismatches;
} tlac_cost_act_stat;

typedef struct {
  const char *act_name;
  int act_id;
  uint64_t work;
  uint64_t ns;
  uint64_t lock_ns;
  int64_t model_work;
  int has_model_work;
  double ratio;
  size_t init_idx;
  size_t trace_len;
  uint32_t *trace_succs;
} tlac_cost_sample;

typedef struct {
  int n_actions;
  tlac_cost_act_stat *per_action;
  size_t n_top_work;
  tlac_cost_sample *top_work;
  size_t n_top_oracle;
  tlac_cost_sample *top_oracle;
  uint64_t total_steps;
  uint64_t budget_violations;
  uint64_t oracle_violations;
} tlac_cost_report;

int tlac_bfs_replay_cost(const tlac_bfs_opts *bfs_opts, const tlac_cost_opts *cost_opts,
                         tlac_bfs_reset_fn on_reset, tlac_cost_step_fn on_step,
                         void *ctx, tlac_bfs_stats *stats, tlac_cost_report *report);
void tlac_cost_report_free(tlac_cost_report *report);
void tlac_cost_report_print(FILE *f, const tlac_cost_report *report);
int tlac_cost_replay_sample(const tlac_cost_sample *sample, tlac_bfs_reset_fn on_reset,
                            tlac_bfs_step_fn on_step, void *ctx);

typedef struct {
  size_t steps;
  size_t init_idx;
  int status;
} tlac_trace_replay_stats;

int tlac_replay_trace_json(const char *json_path, const char *selector,
                           tlac_bfs_reset_fn on_reset, tlac_bfs_step_fn on_step,
                           void *ctx, tlac_trace_replay_stats *stats);

#ifdef __cplusplus
}
#endif
#endif
