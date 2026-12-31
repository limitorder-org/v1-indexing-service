//! The acceptance scenarios of docs/ACCEPTANCE.md, on a local anvil chain loaded with the frozen fixture
//! (`tests/acceptance/fixtures/`, made by `tools/chain/generate.sh`) and compared with the expected results of
//! `tests/acceptance/expected/` (ACCEPTANCE.md 1). Built only with the test-only `fault-injection` feature.

mod ahead;
mod commands;
mod fast_chain;
mod fixture;
mod flip_pending;
mod fork_tool;
mod hourly;
mod live_check;
mod live_random;
mod paused_start;
mod pipeline;
mod reads;
mod scenario_a;
mod scenario_b;
mod scenario_c;
mod scenario_d;
mod scenario_h;
mod scenario_h_chains;
mod scenario_h_leaving;
mod scenario_h_more;
mod scenario_h_race;
mod scenario_l;
mod scenario_l_hedge;
mod scenario_m;
mod shared_pos;
mod support;
mod takeover;
mod token_pending;
mod verify;
mod verify_pause;
mod writer_role;
mod ws_proxy;
