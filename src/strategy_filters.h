#pragma once
#include <string>
#include <algorithm>
#include "arb_config.h"

    class ShardedSignalEngine;   // forward-decl — полное определение в .cpp
namespace arb {


// ════════════════════════════════════════════════════════════════════
// BBO-снимок. Единственный формат, с которым работают фильтры.
// Заполняется вызывающим из get_venue_bbo_full().
// ════════════════════════════════════════════════════════════════════
    struct BBO {
        double bid = 0.0;
        double ask = 0.0;
        double bid_size = 0.0;
        double ask_size = 0.0;
        uint64_t ts_ms = 0;

        bool valid() const { return bid > 0.0 && ask > 0.0; }
        double mid() const { return (bid + ask) * 0.5; }
        double spread_bps() const {
            double m = mid();
            return m > 0.0 ? (ask - bid) / m * 10000.0 : 0.0;
        }
        double top_liq_usd() const {
            return std::min(bid * bid_size, ask * ask_size);
        }
    };

// ════════════════════════════════════════════════════════════════════
// ToxicSignals — переносим из ArbPaperExecutor::ToxicSignals.
// Имена полей и методы (count/reason_string) — как в paper.
// ════════════════════════════════════════════════════════════════════
    struct ToxicSignals {
        bool follower_ofi_adverse     = false;
        bool follower_depth_adverse   = false;
        bool leader_ofi_adverse       = false;
        bool spread_expanded          = false;
        bool follower_flow_adverse    = false;
        bool cross_venue_divergence   = false;

        int count() const {
            return (int)follower_ofi_adverse
                   + (int)follower_depth_adverse
                   + (int)leader_ofi_adverse
                   + (int)spread_expanded
                   + (int)follower_flow_adverse
                   + (int)cross_venue_divergence;
        }

        std::string reason_string() const {
            std::string s;
            auto add = [&](bool v, const char* n) {
                if (v) { if (!s.empty()) s += ","; s += n; }
            };
            add(follower_ofi_adverse,   "fofi");
            add(follower_depth_adverse, "fdepth");
            add(leader_ofi_adverse,     "lofi");
            add(spread_expanded,        "spread");
            add(follower_flow_adverse,  "fflow");
            add(cross_venue_divergence, "xdiv");
            return s;
        }
    };

// ════════════════════════════════════════════════════════════════════
// ToxicityDetector — вынесенный detect_toxicity из paper.
// Держит ссылки на cfg и engine; создаётся ПОСЛЕ set_sharded_engine.
// ════════════════════════════════════════════════════════════════════
    class ToxicityDetector {
    public:
        ToxicityDetector(const ArbConfig& cfg, ShardedSignalEngine& engine)
                : cfg_(cfg), engine_(engine) {}

        ToxicSignals detect(const std::string& symbol,
                            const std::string& follower,
                            const std::string& leader,
                            int direction,
                            double current_spread,
                            double initial_spread,
                            double follower_mid_now,
                            double follower_mid_entry) const;

    private:
        const ArbConfig& cfg_;
        ShardedSignalEngine& engine_;
    };

// ════════════════════════════════════════════════════════════════════
// Inputs / outputs для directional-фильтров
// ════════════════════════════════════════════════════════════════════
    struct EntryInput {
        // Контекст позиции (уже созданной при on_leader_move)
        std::string symbol;
        int         direction = 0;           // +1 long, -1 short
        std::string follower_venue;
        std::string source_venue_name;
        double      oracle_mid_entry  = 0.0;
        double      initial_lag_bps   = 0.0;
        double      strict_mult       = 1.0;

        // Текущий рынок
        BBO follower_bbo;
        BBO leader_bbo;
    };

    struct EntryDecision {
        bool        ok = false;
        std::string reject_reason;

        double computed_size_usd         = 0.0;
        double top_liq_usd               = 0.0;
        double current_lag_bps           = 0.0;
        double entry_spread_bps          = 0.0;
        double expected_entry_slip_bps   = 0.0;
        double expected_net_bps          = 0.0;
        double leader_move_since_signal_bps = 0.0;
        double bbo_hit_px                = 0.0;  // ask(long)/bid(short) — цена, которую бьём
    };

    struct ExitInput {
        int         direction = 0;
        double      entry_px = 0.0;
        double      oracle_mid_entry = 0.0;
        double      entry_follower_spread_bps = 0.0;
        double      order_size_usd = 0.0;
        double      fill_ratio = 1.0;
        double      max_exec_bps = 0.0;         // peak raw_pnl, трекается вызывающим
        uint64_t    entry_ms = 0;

        BBO         follower_bbo;
        BBO         leader_bbo;
        uint64_t    now_ms = 0;
    };

    struct ExitDecision {
        bool        do_exit = false;
        std::string reason;

        double current_exec_bps   = 0.0;  // raw_pnl_bps
        double current_lag_bps    = 0.0;
        double dynamic_stop_bps   = 0.0;
        double tp_min_exec_bps    = 0.0;
    };

// ════════════════════════════════════════════════════════════════════
// StrategyFilters — ядро решений directional.
// НЕ трогает состояние (positions, stats). Только считает.
// Поведение 1:1 с логикой ArbPaperExecutor::do_directional_check.
// ════════════════════════════════════════════════════════════════════
    class StrategyFilters {
    public:
        explicit StrategyFilters(const ArbConfig& cfg) : cfg_(cfg) {}

        // Универсальный расчёт размера: min(max, top_liq * safety), floor = min.
        // Используется directional; spread arb имеет свою формулу (см. paper).
        struct SizeResult {
            bool        ok = false;
            std::string reject_reason;
            double      size_usd = 0.0;
            double      top_liq_usd = 0.0;
        };

        SizeResult compute_size(const BBO& bbo,
                                double max_order_usd,
                                double safety_mult,
                                double min_order_usd,
                                double min_top_liq_usd) const;

        // ── Entry ──
        // Возвращает первое сработавшее условие отказа, иначе ok=true.
        // ВАЖНО: проверки выполняются в том же порядке, что и в paper,
        // чтобы reject_reason совпадал и можно было сравнивать статистику.
        EntryDecision check_directional_entry(const EntryInput& in,
                                              const ToxicSignals& tox) const;

        // ── Exit ──
        ExitDecision check_directional_exit(const ExitInput& in,
                                            const ToxicSignals& tox) const;

        // ── Helper: TP threshold ──
        double compute_tp_min_exec_bps(double exit_top_liq_usd,
                                       double exit_size_usd) const;

    private:
        const ArbConfig& cfg_;
    };

} // namespace arb