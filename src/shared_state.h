#pragma once
#include <mutex>
#include <atomic>
#include <deque>
#include <memory>
#include <vector>
#include <algorithm>
#include <unordered_map>
#include <unordered_set>
#include <pqxx/pqxx>
#include "arb_config.h"

namespace arb {

// ════════════════════════════════════════════════════════════════════
// ToxicTracker — переносим полностью сюда.
// В paper он был членом ArbPaperExecutor; для shared-доступа
// делаем его самостоятельным типом.
// ════════════════════════════════════════════════════════════════════
    class ToxicTracker {
    public:
        void add_markout(double pnl_bps) {
            markout_100ms_bps.push_back(pnl_bps);
            if (markout_100ms_bps.size() > 200) markout_100ms_bps.pop_front();
        }

        double get_p25() const {
            if (markout_100ms_bps.empty()) return 0.0;
            std::vector<double> tmp(markout_100ms_bps.begin(), markout_100ms_bps.end());
            std::sort(tmp.begin(), tmp.end());
            return tmp[tmp.size() / 4];
        }

        std::deque<double> markout_100ms_bps;
    };

// ── Общее знание о рынке (shared paper + live) ──
    struct SharedMarketKnowledge {
        std::mutex mtx;

        std::unordered_set<std::string> db_blacklist;
        std::shared_ptr<ToxicTracker>   toxic_tracker;      // shared_ptr — incomplete ok
        std::atomic<uint64_t>           market_pause_until_ms{0};

        bool is_db_blacklisted(const std::string& sym) const {
            std::lock_guard lk(const_cast<std::mutex&>(mtx));
            return db_blacklist.count(sym) > 0;
        }
        void add_db_blacklist(const std::string& sym) {
            std::lock_guard lk(mtx);
            db_blacklist.insert(sym);
        }
    };

// ── Per-executor state ──
    struct SymbolStats {
        int    n_trades = 0;
        double net_pnl  = 0.0;
        int    n_wins   = 0;
        uint64_t last_reset_ms = 0;
    };

    struct ExecutorState {
        std::mutex mtx;

        std::unordered_map<std::string, uint64_t> symbol_blacklist_until;
        std::unordered_map<std::string, SymbolStats> symbol_stats;
        std::deque<std::pair<uint64_t, double>> recent_pnls;
        std::atomic<uint64_t> strategy_pause_until_ms{0};
        std::unordered_map<std::string, uint64_t> last_trade_time_ms;
        std::unordered_map<std::string, uint64_t> last_signal_time_ms;
        std::unordered_map<std::string, double>   last_signal_spread;
    };

// ── Loaders (реализация в shared_state.cpp) ──
    void load_db_blacklist(pqxx::connection& conn, SharedMarketKnowledge& shared);
    void load_slippage_profiles(pqxx::connection& conn, ArbConfig& cfg);

} // namespace arb