#include "strategy_filters.h"
#include "cross_venue_signal.h"   // ShardedSignalEngine + get_*
#include "sharded_signal_engine.h"
#include <cmath>

namespace arb {

// ════════════════════════════════════════════════════════════════════
// ToxicityDetector — копия ArbPaperExecutor::detect_toxicity,
// только без null-check (engine по ссылке гарантированно жив).
// ════════════════════════════════════════════════════════════════════
    ToxicSignals ToxicityDetector::detect(
            const std::string& symbol,
            const std::string& follower,
            const std::string& leader,
            int direction,
            double current_spread,
            double initial_spread,
            double follower_mid_now,
            double follower_mid_entry) const {

        ToxicSignals toxic_signals;

        // 1. Follower book OFI
        {
            double ofi = engine_.get_follower_ofi(symbol, follower.c_str());
            if (direction > 0 && ofi < -cfg_.dir_toxic_ofi_threshold)
                toxic_signals.follower_ofi_adverse = true;
            if (direction < 0 && ofi >  cfg_.dir_toxic_ofi_threshold)
                toxic_signals.follower_ofi_adverse = true;
        }

        // 2. Follower depth decay
        {
            auto fof = engine_.get_toxic_features(symbol, follower.c_str());
            if (direction > 0 && fof.bid_depth_decay_per_sec > cfg_.dir_toxic_depth_decay_usd)
                toxic_signals.follower_depth_adverse = true;
            if (direction < 0 && fof.ask_depth_decay_per_sec > cfg_.dir_toxic_depth_decay_usd)
                toxic_signals.follower_depth_adverse = true;
        }

        // 3. Leader multi-horizon OFI
        {
            auto lof = engine_.get_toxic_features(symbol, leader.c_str());
            int    align = lof.mh_ofi.alignment();
            double mag   = lof.mh_ofi.magnitude();
            if (mag >= cfg_.dir_toxic_leader_ofi_mag) {
                if (direction > 0 && align == -1) toxic_signals.leader_ofi_adverse = true;
                if (direction < 0 && align == +1) toxic_signals.leader_ofi_adverse = true;
            }
        }

        // 4. Spread expanded
        if (current_spread > initial_spread * 1.5) {
            toxic_signals.spread_expanded = true;
        }

        // 5. Follower trade flow imbalance
        {
            double flow_imbalance = engine_.get_trade_flow_imbalance(symbol, follower.c_str());
            if (direction > 0 && flow_imbalance < -cfg_.dir_toxic_flow_imbalance)
                toxic_signals.follower_flow_adverse = true;
            if (direction < 0 && flow_imbalance >  cfg_.dir_toxic_flow_imbalance)
                toxic_signals.follower_flow_adverse = true;
        }

        // 6. Cross-venue divergence
        if (follower_mid_entry > 0.0 && follower_mid_now > 0.0) {
            double follower_move_bps = (direction > 0)
                                       ? (follower_mid_now - follower_mid_entry) / follower_mid_entry * 10000.0
                                       : (follower_mid_entry - follower_mid_now) / follower_mid_entry * 10000.0;
            if (follower_move_bps < -cfg_.dir_toxic_divergence_bps) {
                toxic_signals.cross_venue_divergence = true;
            }
        }

        return toxic_signals;
    }

// ════════════════════════════════════════════════════════════════════
// Sizing
// ════════════════════════════════════════════════════════════════════
    StrategyFilters::SizeResult StrategyFilters::compute_size(
            const BBO& bbo,
            double max_order_usd,
            double safety_mult,
            double min_order_usd,
            double min_top_liq_usd) const {

        SizeResult r;
        if (!bbo.valid()) {
            r.reject_reason = "NO_BBO";
            return r;
        }

        r.top_liq_usd = bbo.top_liq_usd();

        if (r.top_liq_usd < min_top_liq_usd) {
            r.reject_reason = "TOP_LIQ_TOO_LOW";
            return r;
        }

        r.size_usd = std::min(max_order_usd, r.top_liq_usd * safety_mult);

        if (r.size_usd < min_order_usd) {
            r.reject_reason = "SIZE_TOO_SMALL";
            return r;
        }

        r.ok = true;
        return r;
    }

// ════════════════════════════════════════════════════════════════════
// Entry — порядок проверок повторяет paper:
//   1) sizing (top_liq, computed_size)
//   2) leader BBO avail
//   3) leader reverted
//   4) lag gone (с strict_mult)
//   5) expected_net < min_expected_net
//   6) toxic (>= skip_count → abort; ==1 → ужесточение EV)
// ════════════════════════════════════════════════════════════════════
    EntryDecision StrategyFilters::check_directional_entry(
            const EntryInput& in, const ToxicSignals& tox) const {

        EntryDecision out;

        // 1. Sizing
        auto sz = compute_size(in.follower_bbo,
                               cfg_.dir_max_order_usd,
                               cfg_.dir_top_liq_safety,
                               cfg_.dir_min_order_usd,
                               cfg_.dir_min_top_liq_usd);
        if (!sz.ok) {
            out.reject_reason = sz.reject_reason;
            return out;
        }
        out.computed_size_usd = sz.size_usd;
        out.top_liq_usd       = sz.top_liq_usd;

        // 2. Leader BBO
        if (!in.leader_bbo.valid()) {
            out.reject_reason = "NO_LEADER_BBO";
            return out;
        }
        const double om_now = in.leader_bbo.mid();
        const double safe_oracle_entry = in.oracle_mid_entry > 0.0 ? in.oracle_mid_entry : 1.0;

        // 3. Leader hasn't reverted
        const double leader_move_since_signal = (in.direction > 0)
                                                ? (om_now - safe_oracle_entry) / safe_oracle_entry * 10000.0
                                                : (safe_oracle_entry - om_now) / safe_oracle_entry * 10000.0;
        out.leader_move_since_signal_bps = leader_move_since_signal;

        if (leader_move_since_signal < -cfg_.dir_leader_revert_bps) {
            out.reject_reason = "LEADER_REVERTED";
            return out;
        }

        // 4. Lag
        const double fb = in.follower_bbo.bid;
        const double fa = in.follower_bbo.ask;
        const double current_lag_bps = (in.direction > 0)
                                       ? (om_now - fa) / fa * 10000.0
                                       : (fb - om_now) / om_now * 10000.0;
        out.current_lag_bps = current_lag_bps;

        const double eff_min_lag_bps = cfg_.dir_min_lag_bps * in.strict_mult;
        const double eff_lag_ratio   = std::min(1.0, cfg_.dir_min_lag_ratio * in.strict_mult);
        const double min_lag_bps     = std::max(eff_min_lag_bps,
                                                in.initial_lag_bps * eff_lag_ratio);
        if (current_lag_bps < min_lag_bps) {
            out.reject_reason = "LAG_GONE";
            return out;
        }

        // 5. Expected net
        const double entry_spread_bps = (fa - fb) / ((fb + fa) * 0.5) * 10000.0;
        out.entry_spread_bps = entry_spread_bps;

        const double size_ratio_est = out.computed_size_usd / std::max(out.top_liq_usd, 1.0);
        const double expected_entry_slip =
                cfg_.dir_entry_slippage_base_bps * std::sqrt(size_ratio_est);
        out.expected_entry_slip_bps = expected_entry_slip;

        const double expected_net = current_lag_bps - entry_spread_bps
                                    - cfg_.dir_fee_bps - expected_entry_slip;
        out.expected_net_bps = expected_net;

        const double min_expected_net = (in.strict_mult > 1.0)
                                        ? cfg_.dir_non_leader_extra_ev_bps
                                        : 0.0;
        if (expected_net < min_expected_net) {
            out.reject_reason = "EXPECTED_NET_TOO_LOW";
            return out;
        }

        // 6. Toxic
        const int tox_count = tox.count();
        if (tox_count >= cfg_.dir_toxic_skip_count) {
            out.reject_reason = "TOXIC_" + std::to_string(tox_count);
            return out;
        }
        if (tox_count == 1 && expected_net < cfg_.dir_non_leader_extra_ev_bps) {
            out.reject_reason = "TOXIC_1";
            return out;
        }

        // OK
        out.bbo_hit_px = (in.direction > 0) ? fa : fb;
        out.ok = true;
        return out;
    }

// ════════════════════════════════════════════════════════════════════
// Exit — порядок проверок повторяет paper:
//   1) TRAIL_TP
//   2) TOXIC_EXIT_AGGR  (>= aggressive count)
//   3) TOXIC_EXIT       (>= exit count && raw_pnl <= max_pnl)
//   4) STOP_LOSS
//   5) CONVERGENCE
// ════════════════════════════════════════════════════════════════════
    double StrategyFilters::compute_tp_min_exec_bps(
            double exit_top_liq_usd, double exit_size_usd) const {
        const double size_ratio = exit_size_usd / std::max(exit_top_liq_usd, 1.0);
        const double expected_exit_slip = std::min(
                15.0,
                cfg_.dir_exit_slippage_base_bps * std::sqrt(std::max(size_ratio, 0.01)));
        return cfg_.dir_fee_bps + expected_exit_slip + 2.0;
    }

    ExitDecision StrategyFilters::check_directional_exit(
            const ExitInput& in, const ToxicSignals& tox) const {

        ExitDecision out;
        if (!in.follower_bbo.valid() || !in.leader_bbo.valid()) {
            return out;   // нет данных — не выходим
        }

        const double fb = in.follower_bbo.bid;
        const double fa = in.follower_bbo.ask;
        const double om_now = in.leader_bbo.mid();

        const double safe_entry_px     = in.entry_px > 0.0 ? in.entry_px : 1.0;
        const double safe_oracle_entry = in.oracle_mid_entry > 0.0 ? in.oracle_mid_entry : 1.0;

        const double exit_px = (in.direction > 0) ? fb : fa;

        const double current_lag_bps = (in.direction > 0)
                                       ? (om_now - exit_px) / exit_px * 10000.0
                                       : (exit_px - om_now) / om_now * 10000.0;
        out.current_lag_bps = current_lag_bps;

        const double raw_pnl_bps = (in.direction > 0)
                                   ? (exit_px - safe_entry_px) / safe_entry_px * 10000.0
                                   : (safe_entry_px - exit_px) / safe_entry_px * 10000.0;
        out.current_exec_bps = raw_pnl_bps;

        const double dynamic_stop_bps = std::max(
                in.entry_follower_spread_bps + cfg_.dir_fee_bps + 7.0, 15.0);
        out.dynamic_stop_bps = dynamic_stop_bps;

        const uint64_t time_in_trade_ms =
                (in.now_ms > in.entry_ms) ? (in.now_ms - in.entry_ms) : 0;

        // 1. TRAIL_TP — используем peak = max(max_exec_bps, raw_pnl_bps)
        //    (эквивалентно paper: it->max_exec_bps обновляется перед проверкой)
        const double peak_exec_bps = std::max(in.max_exec_bps, raw_pnl_bps);
        const double exit_size_usd = in.order_size_usd * in.fill_ratio;
        const double exit_top_liq  = in.follower_bbo.top_liq_usd();
        const double tp_min        = compute_tp_min_exec_bps(exit_top_liq, exit_size_usd);
        out.tp_min_exec_bps = tp_min;

        if (cfg_.dir_tp_enabled &&
            peak_exec_bps >= cfg_.dir_tp_markout_bps &&
            (peak_exec_bps - raw_pnl_bps) >= cfg_.dir_trail_gap_bps &&
            raw_pnl_bps > tp_min) {
            out.do_exit = true;
            out.reason  = "TRAIL_TP";
            return out;
        }

        // 2. TOXIC_EXIT_AGGR
        const int tox_count = tox.count();
        if (tox_count >= cfg_.dir_toxic_exit_aggressive) {
            out.do_exit = true;
            out.reason  = "TOXIC_EXIT_AGGR";
            return out;
        }

        // 3. TOXIC_EXIT
        if (tox_count >= cfg_.dir_toxic_exit_count &&
            raw_pnl_bps <= cfg_.dir_toxic_exit_max_pnl_bps) {
            out.do_exit = true;
            out.reason  = "TOXIC_EXIT";
            return out;
        }

        // 4. STOP_LOSS
        if (raw_pnl_bps <= -dynamic_stop_bps) {
            out.do_exit = true;
            out.reason  = "STOP_LOSS";
            return out;
        }

        // 5. CONVERGENCE
        if (current_lag_bps <= cfg_.dir_convergence_threshold_bps && time_in_trade_ms >= 200) {
            const double leader_still_moved_bps = (in.direction > 0)
                                                  ? (om_now - safe_oracle_entry) / safe_oracle_entry * 10000.0
                                                  : (safe_oracle_entry - om_now) / safe_oracle_entry * 10000.0;
            if (leader_still_moved_bps > 0.0) {
                out.do_exit = true;
                out.reason  = "CONVERGENCE";
                return out;
            }
        }

        return out;
    }

} // namespace arb