#pragma once
#include <string>
#include <vector>
#include <unordered_map>
#include <cstdint>

namespace arb {

// ════════════════════════════════════════════════════════════════════
// Paper-ONLY: параметры симулятора. Live НИКОГДА не читает эти поля.
// ════════════════════════════════════════════════════════════════════
    struct PaperSimConfig {
        uint64_t execution_latency_ms = 80;

        // Directional sim
        uint64_t dir_entry_latency_ms  = 120;
        uint64_t dir_exit_latency_ms   = 180;
        double   dir_latency_sigma     = 0.5;
        double   dir_outlier_prob      = 0.05;
        uint64_t dir_outlier_extra_ms  = 500;
        double   dir_reject_prob       = 0.03;
        double   dir_max_fill_multiplier = 3.0;
        double   hedge_fail_pct        = 0.02;

        // MM sim
        double   mm_fill_prob_base     = 0.3;
        double   mm_fill_prob_div      = 100.0;
        double   mm_adverse_prob       = 0.3;
        double   mm_adverse_move_bps   = 15.0;
        double   mm_reject_prob        = 0.05;
    };

// ════════════════════════════════════════════════════════════════════
// Live-ONLY: параметры реального исполнения.
// ════════════════════════════════════════════════════════════════════
    struct LiveExecConfig {
        double   max_notional_usd         = 100.0;
        double   min_balance_buffer_usd   = 5.0;
        int      rate_limit_orders_per_sec = 10;
        uint64_t order_timeout_ms         = 2000;
        uint64_t reconnect_cancel_ms      = 5000;
        bool     post_only                = true;
        double   min_fill_ratio_accept    = 0.9;
    };

// ════════════════════════════════════════════════════════════════════
// SHARED: используется обоими executor'ами.
// ════════════════════════════════════════════════════════════════════
    struct ArbConfig {
        // ── Slippage / fees ──
        double fee_bps                = 0.0;
        double default_slippage_bps   = 5.0;
        double leader_slippage_bps    = 2.0;
        std::unordered_map<std::string, double> venue_slippage;
        std::unordered_map<std::string, double> symbol_slippage_profile;

        // ── Spread arb sizing ──
        double arb_max_order_usd  = 100.0;
        double arb_min_order_usd  = 10.0;
        double arb_top_liq_safety = 0.3;

        // ── Directional ──
        double   dir_min_net_move_bps          = 20.0;
        double   dir_min_top_liq_usd           = 5000.0;
        double   dir_max_order_usd             = 100.0;
        double   dir_min_order_usd             = 10.0;
        double   dir_top_liq_safety            = 0.3;
        double   dir_fee_bps                   = 5.0;
        double   dir_entry_slippage_base_bps   = 2.0;
        double   dir_exit_slippage_base_bps    = 2.0;
        double   dir_min_lag_bps               = 15.0;
        double   dir_min_lag_ratio             = 0.5;
        uint64_t dir_exit_timeout_ms           = 5000;
        uint64_t dir_max_hold_ms               = 3000;
        bool     dir_tp_enabled                = true;
        double   dir_tp_markout_bps            = 12.0;
        double   dir_trail_gap_bps             = 5.0;
        double   dir_convergence_threshold_bps = 3.0;
        double   dir_leader_revert_bps         = 15.0;
        double   dir_global_kill_bps           = -100.0;
        uint64_t dir_global_kill_window_ms     = 300000;
        uint64_t dir_global_kill_pause_ms      = 900000;
        int      dir_auto_blacklist_n          = 5;
        double   dir_auto_blacklist_net_bps    = -15.0;
        double   dir_toxic_ofi_threshold       = 0.5;
        double   dir_toxic_depth_decay_usd     = 1000.0;
        double   dir_toxic_leader_ofi_mag      = 0.5;
        double   dir_toxic_flow_imbalance      = 0.5;
        double   dir_toxic_divergence_bps      = 5.0;
        int      dir_toxic_skip_count          = 2;
        int      dir_toxic_exit_count          = 2;
        int      dir_toxic_exit_aggressive     = 3;
        double   dir_toxic_exit_max_pnl_bps    = 5.0;
        double   dir_non_leader_lag_mult       = 1.5;
        double   dir_non_leader_extra_ev_bps   = 3.0;
        double   dir_min_fill_ratio            = 0.9;   // live: abort if < ; paper: sim

        // ── MM ──
        bool        mm_enabled                = false;
        std::string mm_follower_venue         = "bybit";
        std::vector<std::string> mm_symbols;
        double   mm_quote_size_usd            = 50.0;
        uint64_t mm_hedge_delay_ms            = 100;
        double   mm_maker_fee_bps             = -1.0;
        double   mm_taker_fee_bps             = 5.0;
        double   mm_edge_bps                  = 3.0;
        double   mm_oracle_lag_bps            = 2.0;
        uint64_t mm_max_bbo_age_ms            = 200;
        double   mm_max_spread_bps            = 20.0;
        double   mm_min_top_liq_usd           = 5000.0;
        uint64_t mm_cooldown_ms               = 500;
        int      mm_max_fills_per_minute      = 20;
        int      mm_circuit_breaker_fills     = 30;
        double   mm_max_fill_vs_oracle_bps    = 100.0;

        // ── Nested sub-configs ──
        PaperSimConfig  paper;
        LiveExecConfig  live;
    };

} // namespace arb