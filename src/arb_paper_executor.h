#pragma once
#include <boost/asio.hpp>
#include <pqxx/pqxx>
#include <memory>
#include <mutex>
#include <string>
#include <vector>
#include <functional>
#include <optional>
#include "arb_logger.h"
#include "sharded_signal_engine.h"
#include "strategy_filters.h"
#include <unordered_set>   // <--- ДОБАВИТЬ
#include <boost/asio/steady_timer.hpp> // если еще нет
#include <queue>
#include <thread>
#include <condition_variable>
#include <atomic>
#include "i_order_router.h"
#include "paper_execution_model.h"

namespace net = boost::asio;

class CrossVenueSignalEngine;
enum class PosState {
    IDLE,             // создана в on_leader_move, ждём entry_ms
    ENTRY_SUBMITTED,  // ордер ушёл в router, ждём callback
    ENTERED,          // entry filled, ведём позицию
    EXIT_SUBMITTED,   // exit ордер ушёл, ждём callback
    CLOSED,           // готово (используется редко — позиция сразу удаляется)
    ABORTED
};

class ArbPaperExecutor {
public:
    void set_sharded_engine(std::shared_ptr<ShardedSignalEngine> engine);

//    struct Config {
//        // 1. Задержка исполнения.
//        // 60 мс (ваше обнаружение) + ~140 мс (сетевой round-trip ордера РФ↔SG) = 200 мс.
//        // Ставим 200, чтобы симуляция была честной к реальности из РФ.
//        uint64_t execution_latency_ms = 70;
//
//        // 2. Минимальный чистый профит. Оставляем 4.0, это хороший фильтр.
//
//        // 3. Минимальная длительность спреда.
//        // ВАЖНО: Она должна быть БОЛЬШЕ, чем ваше среднее leader_to_detect_ms (60-80 мс),
//        // плюс небольшой запас на то, чтобы спред не схлопнулся в момент отправки ордера.
//        // Ставим 150 мс. Всё, что живет <150 мс, вы просто не успеете поймать из РФ.
//// ── Execution model ──
//        double dir_entry_slippage_base_bps = 3.0;   // slippage при size_ratio=1.0
//        double dir_exit_slippage_base_bps  = 3.0;   // то же для выхода
//        double dir_max_fill_multiplier     = 0.25;   // max fillable = top_liq * this
//        double dir_min_fill_ratio          = 0.5;   // reject если partial fill < этого
//        double dir_reject_prob             = 0.002; // 0.2% шанс reject от биржи
//        double dir_latency_sigma           = 0.4;   // lognormal sigma для jitter
//        // 4. Комиссии и проскальзывание.
//        // Оставляем повышенными, так как альткоины (LUNC, BLUR) именно такие.
//        double   fee_bps              = 22.0;
//        double dir_fee_bps = 12.0;
//        double   hedge_fail_pct       = 0.02;
//        double   default_slippage_bps = 3.5;
//        double bingx_fee_bps = 5.0;
//        double bingx_slippage_bps = 4.0;
//        std::unordered_map<std::string, double> symbol_slippage_profile;
//        uint64_t dir_entry_latency_ms       = 180;    // taker order send
//        uint64_t dir_exit_latency_ms  = 180;   // NEW
//
//        // Outlier model: 1% запросов "зависают" на 0.5-1.5 сек
//        double dir_outlier_prob       = 0.01;
//        uint64_t dir_outlier_extra_ms = 800;
//        uint64_t dir_exit_timeout_ms        = 2000;   // 5s max hold
//        double   dir_convergence_threshold_bps = 2.0; // exit когда spread < 2 bps
//        double   dir_stop_loss_bps          = 10.0;   // exit при adverse
//        double   dir_min_net_move_bps       = 10.0;   // skip если expected net < 15 bps
//
//        std::unordered_map<std::string, double> venue_slippage = {
//                {"bybit", 3.0},
//                {"bitunix", 4.5},
//                {"okx", 2.5},
//                {"bingx", 3.5},
//                {"htx", 3.5},
//        };
//        double leader_slippage_bps = 3.0;    // hedge leg slippage
//        double stop_slippage_bps = 3.0;
//
//        double dir_tp_markout_bps     = 20.0;    // если markout >= 15 bps — можно выходить
//        double dir_trail_gap_bps      = 10.0;     // trailing: выходим, когда откат от max_markout >= 8 bps
//        double dir_max_hold_ms        = 3000;    // HARD LIMIT — выйти принудительно, даже без условия
//        bool   dir_tp_enabled         = true;
//
//        double dir_max_order_usd     = 200.0;   // upper cap (бывший фикс)
//        double dir_min_order_usd     = 10.0;    // floor — skip if size below
//        double dir_top_liq_safety    = 0.30;    // take at most 50% of top level
//        double dir_min_top_liq_usd   = 120.0;
//        double dir_min_lag_ratio          = 0.10;    // lag must retain >= 30% of signal
//        double dir_min_lag_bps            = 3.0;    // absolute floor for lag at entry
//        double dir_leader_revert_bps      = 50.0;    // abort if leader reverted >= 15 bps
//        double dir_auto_blacklist_n       = 5;       // trades
//        double dir_auto_blacklist_net_bps = -15.0;   // net sum threshold
//        double dir_global_kill_bps        = -50.0;   // sum over window
//        double dir_global_kill_window_ms  = 300'000; // 5 min
//        double dir_global_kill_pause_ms   = 900'000; // 15 min
//        double arb_max_order_usd = 200;
//        double arb_top_liq_safety = 0.70;
//        double arb_min_order_usd = 10.0;   // skip if computed_size < 50 (убьёт BTWUSDT $0.60)
//        double arb_min_liq_usd   = 20.0;   // skip if available_liquidity_usd < 20
//
//        double leader_override_move_bps = 100.0;   // большой move проходит даже от не-лидера
//
//        // non-leader → stricter filters ──
//// Если source_venue не является подтверждённым лидером — сигнал слабый
//// (лаг скорее всего схлопнулся), но не игнорируем полностью. Вместо этого
//// требуем больший lag / больший EV, чтобы прошли только сильные сигналы.
//        double leader_non_leader_lag_mult   = 1.5;  // multiplier for dir_min_lag_bps
//        double leader_non_leader_ratio_mult = 1.3;  // multiplier for dir_min_lag_ratio (capped at 1.0)
//        double dir_non_leader_extra_ev_bps  = 2.0;  // extra EV buffer (bps) for non-leader
//
//        // ── Toxic v2 ──
//        double dir_toxic_ofi_threshold     = 0.3;     // |follower OFI| > threshold = adverse
//        double dir_toxic_depth_decay_usd   = 2000.0;  // $/sec threshold for "significant" depth decay
//        double dir_toxic_leader_ofi_mag    = 0.1;     // |leader mh_ofi magnitude| threshold
//        double dir_toxic_extra_lag_mult    = 1.5;     // extra strict lag when toxic signal present
//        int    dir_toxic_skip_count        = 2;       // skip entry if >= this many toxic signals
//
//        // ── Toxic v2 — расширение ──
//        double dir_toxic_flow_imbalance    = 0.4;    // volume-based flow imbalance threshold
//        double dir_toxic_divergence_bps    = 15.0;   // follower движется против нас > threshold
//
//        // ── TOXIC_EXIT (protective exit) ──
//        int    dir_toxic_exit_count        = 2;     // 2+ adverse signals + we're in red → exit
//        int    dir_toxic_exit_aggressive   = 3;     // 3+ adverse signals → exit even in green
//        double dir_toxic_exit_max_pnl_bps  = 0.0;   // exit only if raw_pnl <= this (0 = "in red")
//
//        // ── Maker-first MM (v1) ──
//        bool   mm_enabled = true;
//        std::vector<std::string> mm_symbols;         // watchlist (populate in main.cpp)
//        std::string mm_follower_venue = "bybit";     // where we quote (v1: fixed)
//        double mm_edge_bps            = 20.0;         // quote at oracle ± edge
//        double mm_maker_fee_bps       = -2.0;         // maker rebate (receive = negative)
//        double mm_taker_fee_bps       = 12.0;         // taker fee (hedge leg)
//        double mm_quote_size_usd      = 100.0;
//        double mm_min_top_liq_usd     = 100.0;
//        double mm_max_spread_bps      = 100.0;        // skip if follower spread > this
//        double mm_hedge_delay_ms      = 50;
//        double mm_reject_prob         = 0.001;
//
//        // ── MM safety (критично) ──
//        uint64_t mm_max_bbo_age_ms         = 1000;    // skip if follower BBO stale > 1s
//        uint64_t mm_cooldown_ms            = 5000;    // 5s между fills per symbol
//        uint64_t mm_max_fills_per_minute   = 30;      // hard cap per minute
//        uint64_t mm_circuit_breaker_fills  = 100;     // window: 60s, при 100 fills — стоп
//        double   mm_max_fill_vs_oracle_bps = 150.0;   // sanity: fill далеко от oracle → skip
//
//// ── MM realism model ──
//// fill_prob: вероятность что наш quote реально получит fill при дислокации.
//// В реальности другие MM котируют ближе к oracle — мы в хвосте очереди.
//// Формула: fill_prob = base + (dislocation_bps - edge) / div
//        double   mm_fill_prob_base = 0.4;   // при dislocation = edge → 20% fill
//        double   mm_fill_prob_div  = 200.0; // при +200 bps dislocation → 100% fill
//
//// adverse_selection: часть fills будет adverse (агрессор не хеджировался на binance)
//        double   mm_adverse_prob      = 0.30;   // 30% fills adverse
//        double   mm_adverse_move_bps  = 5.0;    // adverse shift за 50ms
//
//// oracle_lag: наша котировка основана на устаревшем oracle (пока сигнал шёл до нас)
//        double   mm_oracle_lag_bps = 2.0;    // 180ms → ~2 bps сдвига oracle
//    };

    using Config = arb::ArbConfig;

    struct Stats {
        uint64_t total_opps       = 0;
        uint64_t total_executed   = 0;   // дошло до execution check
        uint64_t filled           = 0;
        uint64_t profitable       = 0;
        double   sum_spread_detect = 0.0;
        double   sum_spread_exec   = 0.0;
        double   sum_pnl_bps       = 0.0;
        uint64_t dir_signals          = 0;
        uint64_t dir_skipped_net      = 0;   // < min_net_move_bps
        uint64_t dir_opened           = 0;
        uint64_t dir_closed           = 0;
        uint64_t dir_conv_exits       = 0;
        uint64_t dir_timeout_exits    = 0;
        uint64_t dir_sl_exits         = 0;
        double   dir_sum_pnl_bps      = 0.0;
        uint64_t dir_skipped_negative = 0;   // NEW
        uint64_t dir_profitable       = 0;   // NEW
        uint64_t dir_skipped_spread = 0;
        uint64_t dir_skipped_move = 0;
        uint64_t dir_skipped_reversal = 0;
        double sum_pnl_usd = 0.0;      // ← NEW: sum of realized pnl in $
        uint64_t dir_aborted_thin = 0; // ← NEW: aborts because computed size too small
        uint64_t dir_skipped_thin = 0;
        double dir_sum_pnl_usd = 0.0;
        uint64_t dir_rejected = 0;
        uint64_t dir_skipped_not_leader = 0;
        uint64_t dir_non_leader_signals = 0;
        uint64_t dir_skipped_toxic = 0;
        uint64_t dir_toxic_exits = 0;
    };
// Called from CrossVenueSignalEngine leader_move_callback
    void on_leader_move(const std::string& symbol, int source_venue, double move_bps,
                        double binance_bid, double binance_ask,
                        uint64_t detected_ms);

    ArbPaperExecutor(boost::asio::io_context& ioc,
                     const std::string& conn_str,
                     const Config& cfg);

    void start();
    void stop();

    // Called from ArbLogger::record path (via callback) — schedule execution
    void on_opportunity(const ArbLogger::Opportunity& opp);

    Stats get_stats() const;


private:
    std::shared_ptr<ShardedSignalEngine> sharded_engine_;
    struct MarkoutData {
        double entry_mid = 0.0;
        double mid_100ms = 0.0, mid_500ms = 0.0, mid_1000ms = 0.0;
        uint64_t t_100ms = 0, t_500ms = 0, t_1000ms = 0;
    };
    void schedule_tick();
    void tick();
    void persist(const std::string& symbol, int direction,
                 uint64_t detected_ms, uint64_t executed_ms,
                 uint64_t latency_ms,
                 double spread_at_detect, double spread_at_exec,
                 double realized_pnl, bool filled,
                 double liquidity_usd, double slippage_bps, // <-- НОВОЕ
                 bool hedge_fail, const std::string& reason, std::string leader_venue,    // ← НОВОЕ
    std::string follower_venue, double order_size_usd, double filled_usd, double fill_ratio);

    struct PendingExec {
        std::string symbol;
        int         direction;
        uint64_t    detected_ms;
        uint64_t    exec_at_ms;
        double      spread_at_detect;
        std::string leader_venue;    // ← НОВОЕ
        std::string follower_venue;  // ← НОВОЕ
        bool is_suspicious = false;
    };

    net::io_context& ioc_;
    net::steady_timer timer_;
    std::string pg_conn_str_;
    std::shared_ptr<pqxx::connection> conn_;
    Config cfg_;

    mutable std::mutex mtx_;
    std::vector<PendingExec> pending_;
    Stats stats_;
    std::atomic<bool> running_{false};
    std::unordered_set<std::string> blacklist_;
    boost::asio::steady_timer autoblock_timer_; // <--- НОВЫЙ ТАЙМЕР

    void schedule_autoblock();  // <--- ОБЪЯВЛЕНИЕ
    void do_autoblock();
    void load_slippage_profiles();

    struct DirectionalPosition {
        uint64_t id;
        std::string symbol;
        int         direction;
        std::string follower_venue;
        double      entry_px;
        double oracle_mid_entry = 0.0;
        double      spread_at_entry_bps;
        double      move_bps;
        uint64_t    detected_ms;
        uint64_t    entry_ms;
        uint64_t    expected_exit_ms;   // entry_ms + timeout
        double entry_follower_spread_bps = 0.0;
        bool   entered          = false;
        double detect_px        = 0.0;
        double entry_spread_bps = 0.0;
        double follower_bid_entry = 0.0;
        double follower_ask_entry = 0.0;
        int         source_venue      = 0;              // 0=binance, 3=okx
        double max_markout_bps = 0.0;
        std::string source_venue_name = "binance";      // для get_venue_bbo
        MarkoutData markouts;
        double max_exec_bps = -1e9;      // max executable raw PnL (до fee)
        double initial_lag_bps = 0.0;    // lag at signal time (для lag re-check)
        double order_size_usd = 0.0;
        double entry_slippage_bps = 0.0;
        double exit_slippage_bps  = 0.0;
        double fill_ratio         = 1.0;
        double filled_usd         = 0.0;   // фактически исполненный размер
        double strict_mult = 1.0;
        PosState    state             = PosState::IDLE;
        std::string entry_cid;
        double      expected_entry_px = 0.0;
        std::string exit_cid;
        double      expected_exit_px  = 0.0;
        uint64_t    exit_submit_ms    = 0;
        std::string exit_reason;     // ← добавь
    };

    void on_order_update(const arb::OrderUpdate& u);


    // ═══ NEW: per-symbol статистика + global kill-switch ═══
    struct SymbolStats {
        uint64_t last_reset_ms = 0;
        int n_trades = 0;
        int n_wins = 0;
        double net_pnl = 0.0;
    };
    std::unordered_map<std::string, SymbolStats> symbol_stats_;
    std::deque<std::pair<uint64_t, double>> recent_pnls_;   // (ts, pnl)

    struct ToxicFillTracker {
        std::deque<double> markout_100ms_bps;
        mutable std::mutex mtx;   // FIX: get_p25() читался из shard thread без лока

        void add_markout(double pnl_bps) {
            std::lock_guard lk(mtx);
            markout_100ms_bps.push_back(pnl_bps);
            if (markout_100ms_bps.size() > 20) markout_100ms_bps.pop_front();
        }
        double get_p25() const {
            std::lock_guard lk(mtx);
            if (markout_100ms_bps.size() < 10) return 0.0;
            std::vector<double> sorted(markout_100ms_bps.begin(), markout_100ms_bps.end());
            std::sort(sorted.begin(), sorted.end());
            return sorted[(sorted.size() * 25) / 100];
        }
    };
    ToxicFillTracker toxic_tracker_;
    std::atomic<uint64_t> strategy_pause_until_ms_{0};
    std::unordered_map<std::string, uint64_t> symbol_blacklist_until_;

    // ═══ 3. Atomic Toxic Through Detection ═══
    std::atomic<bool> toxic_through_detected_{false};
    std::atomic<double> toxic_through_price_{0.0};


    std::vector<DirectionalPosition> dir_positions_;
    uint64_t next_dir_id_ = 1;
    boost::asio::steady_timer dir_timer_;
    void schedule_directional_check();
    void do_directional_check();
    void persist_directional(const DirectionalPosition& pos,
                             double exit_px, const char* reason, double follower_bid_entry, double follower_ask_entry,
                             uint64_t exit_ms,
                             double realized_pnl_bps, double fee_bps, double mid_100ms, double mid_500ms, double order_size_usd, double filled_usd, double fill_ratio);

    void do_autoblock_directional();
    std::unordered_map<std::string, bool> active_positions_;
    std::unordered_map<std::string, uint64_t> last_exec_time_ms_;
    std::unordered_map<std::string, uint64_t> last_signal_time_ms_;
    std::unordered_map<std::string, double> last_signal_spread_;
    std::unordered_map<std::string, uint64_t> last_dir_trade_time_ms_;

    struct SuspiciousTracker {
        std::deque<double> recent_pnls;
        size_t max_window = 20; // Анализируем последние 20 исполненных suspicious-сделок

        void add_result(double pnl_bps) {
            recent_pnls.push_back(pnl_bps);
            if (recent_pnls.size() > max_window) {
                recent_pnls.pop_front();
            }
        }

        // Возвращает true, если статистику можно считать "безопасной" для торговли
        bool is_safe_to_trade() const {
            // 1. Нужно минимум 5 сделок, чтобы статистика имела смысл
            if (recent_pnls.size() < 5) {
                return false; // Недостаточно данных, играем осторожно (блокируем)
            }

            int wins = 0;
            double total_pnl = 0.0;
            for (double pnl : recent_pnls) {
                if (pnl > 0.0) wins++;
                total_pnl += pnl;
            }

            double win_rate = static_cast<double>(wins) / recent_pnls.size();
            double avg_pnl = total_pnl / recent_pnls.size();

            // 2. Эвристика: разрешаем, если win rate > 60% И средний PnL > 2.0 bps
            // (Эти пороги можно настроить под себя)
            return (win_rate > 0.30) && (avg_pnl > 10.0);
        }
    };

        // ═══ АСИНХРОННАЯ ЗАПИСЬ В БД ═══
        struct PaperRecord {
            std::string symbol;
            int direction;
            uint64_t detected_ms;
            uint64_t exec_at_ms;
            uint64_t latency_ms;
            double spread_at_detect;
            double spread_at_exec;
            double realized_pnl;
            bool filled;
            double available_liquidity_usd;
            double spread_expansion_bps;
            bool hedge_failed;
            std::string reject_reason;
            std::string leader_venue;    // ← НОВОЕ
            std::string follower_venue;  // ← НОВОЕ
            double modelled_slippage_bps = 0.0;
            double order_size_usd = 0.0;   // intended (computed_size до fill_prob)
            double filled_usd     = 0.0;   // фактически исполнено: 0 если !filled
            double fill_ratio     = 0.0;
        };

        struct DirectionalRecord {
            DirectionalPosition pos;
            double exit_px;
            std::string reason;
            double follower_bid_entry;
            double follower_ask_entry;
            uint64_t exit_ms;
            double realized_pnl;
            double fee_bps;
            double markout_100ms_mid;
            double markout_500ms_mid;
            double order_size_usd = 0.0;
        };

        // Очереди и синхронизация
        std::queue<PaperRecord> paper_queue_;
        std::queue<DirectionalRecord> dir_queue_;
        std::mutex db_mtx_;
        std::condition_variable db_cv_;
        std::thread db_writer_thread_;
        std::atomic<bool> running_db_{false};

        void db_writer_loop();
        void async_persist(PaperRecord&& record);
        void async_persist_directional(DirectionalRecord&& record);
        // ═══════════════════════════════════

        // ... остальные существующие поля ...

    std::unordered_map<std::string, SuspiciousTracker> symbol_suspicious_tracker_;
    std::mutex tracker_mtx_;
    mutable std::mutex db_conn_mtx_;
    void ensure_connection_locked();   // must hold db_conn_mtx_

    struct ToxicSignals {
        bool follower_ofi_adverse   = false;   // follower OFI против нас
        bool follower_depth_adverse = false;   // ликвидность на adverse стороне съедается
        bool leader_ofi_adverse     = false;   // leader OFI aligned против нас
        bool spread_expanded        = false;   // спред расширился > 1.5x
        bool follower_flow_adverse     = false;  // volume-based trade flow imbalance
        bool cross_venue_divergence    = false;  // follower mid движется против нас

        int count() const {
            return static_cast<int>(follower_ofi_adverse)
                   + static_cast<int>(follower_depth_adverse)
                   + static_cast<int>(leader_ofi_adverse)
                   + static_cast<int>(spread_expanded)
                   + static_cast<int>(follower_flow_adverse)
                   + static_cast<int>(cross_venue_divergence);
        }

        std::string reason_string() const {
            std::string r;
            if (follower_ofi_adverse)   r += "ofi,";
            if (follower_depth_adverse) r += "depth,";
            if (leader_ofi_adverse)     r += "leader_ofi,";
            if (spread_expanded)        r += "spread,";
            if (follower_flow_adverse)  r += "flow,";
            if (cross_venue_divergence) r += "diverg,";
            if (!r.empty() && r.back() == ',') r.pop_back();
            return r;
        }
    };

    arb::ToxicSignals detect_toxicity(
            const std::string& symbol,
            const std::string& follower,
            const std::string& leader,
            int direction,
            double current_spread,
            double initial_spread,
            double follower_mid_now,
            double follower_mid_entry) const;

    struct MMPosition {
        uint64_t id = 0;
        std::string symbol;
        std::string maker_venue;
        std::string hedger_venue;
        std::string oracle_venue = "binance";
        int    direction = 0;           // +1 long, -1 short
        double entry_px = 0.0;
        double entry_size_usd = 0.0;
        double entry_filled_usd = 0.0;
        double entry_fill_ratio = 0.0;
        uint64_t entry_ms = 0;
        uint64_t hedge_due_ms = 0;
        double oracle_mid_at_entry = 0.0;
        bool   hedged = false;
        uint64_t hedge_ms = 0;
        double hedge_px = 0.0;
        double hedge_slippage_bps = 0.0;
        double hedge_fill_ratio = 0.0;
        double realized_pnl_bps = 0.0;
        double realized_pnl_usd = 0.0;
        std::string exit_reason;

        bool   hedge_px_override = false;
        double adverse_shift_bps = 0.0;
    };

    std::unordered_map<std::string, uint64_t> mm_last_fill_ms_;
    uint64_t mm_minute_window_start_ms_ = 0;
    uint64_t mm_fills_this_minute_ = 0;
    uint64_t mm_cb_window_start_ms_ = 0;
    uint64_t mm_cb_fills_ = 0;

    struct MMStats {
        uint64_t fills = 0;
        uint64_t hedged = 0;
        uint64_t hedge_failed = 0;
        uint64_t profitable = 0;
        double   pnl_bps_sum = 0.0;
        double   pnl_usd_sum = 0.0;
    };

// State:
    std::vector<MMPosition> mm_positions_;
    uint64_t next_mm_id_ = 1;
    MMStats mm_stats_;
    boost::asio::steady_timer mm_timer_;
    uint64_t mm_last_diag_ms_ = 0;

// Methods:
    void mm_start();
    void mm_stop();
    void mm_schedule_tick();
    void mm_tick();
    void mm_process_symbol(const std::string& symbol);
    void mm_execute_hedges();
    void mm_execute_hedge(MMPosition& pos);
    void mm_persist(const MMPosition& pos);
    std::string mm_select_hedger(const std::string& symbol,
                                 const std::string& maker_venue, int direction);

    arb::StrategyFilters                          filters_;
    std::unique_ptr<arb::ToxicityDetector>        tox_detector_;

    std::string make_cid(const std::string& tag, uint64_t pos_id) const;
    void process_exit_close(const DirectionalPosition& pos,
                            double exit_px,
                            const std::string& reason);
    std::unique_ptr<arb::IOrderRouter> router_;
};