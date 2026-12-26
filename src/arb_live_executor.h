#pragma once
#include <boost/asio.hpp>
#include <memory>
#include <vector>
#include <deque>
#include "arb_config.h"
#include "shared_state.h"
#include "i_order_router.h"
#include "cross_venue_signal.h"

namespace arb {

    struct DirectionalPosition {
        uint64_t id = 0;
        std::string symbol;
        int direction = 0;                 // +1 long, -1 short
        std::string follower_venue;
        std::string source_venue_name;
        uint64_t detected_ms = 0;

        // Entry (submit)
        std::string entry_cid;
        uint64_t entry_submit_ts_ms = 0;
        uint64_t entry_ack_ts_ms = 0;
        uint64_t entry_fill_ts_ms = 0;
        uint64_t entry_ms = 0;
        double   expected_entry_px = 0.0;  // что ждали на submit
        double   entry_px = 0.0;           // реальный avg fill
        double   entry_slippage_bps = 0.0;
        double   order_size_usd = 0.0;
        double   filled_usd = 0.0;
        double   fill_ratio = 0.0;
        bool     entered = false;

        // Context
        double oracle_mid_entry = 0.0;
        double follower_bid_entry = 0.0;
        double follower_ask_entry = 0.0;
        double spread_at_entry_bps = 0.0;
        double move_bps = 0.0;
        double initial_lag_bps = 0.0;
        double strict_mult = 1.0;

        // Exit
        std::string exit_cid;
        uint64_t exit_submit_ts_ms = 0;
        uint64_t exit_fill_ts_ms = 0;
        double   exit_px = 0.0;
        std::string exit_reason;

        // Markouts
        struct {
            uint64_t t_100ms = 0; double mid_100ms = 0.0;
            uint64_t t_500ms = 0; double mid_500ms = 0.0;
            uint64_t t_1000ms = 0; double mid_1000ms = 0.0;
            double entry_mid = 0.0;
        } markouts;
    };

    struct DirectionalLiveRecord {
        DirectionalPosition pos;
        double exit_px = 0.0;
        std::string reason;
        uint64_t exit_ms = 0;
        double realized_pnl_bps = 0.0;
        double realized_pnl_usd = 0.0;
        double fee_bps = 0.0;
        double markout_100ms_bps = 0.0;
        double markout_500ms_bps = 0.0;
        double markout_1000ms_bps = 0.0;
    };

    enum class PosState {
        IDLE,             // сигнал получен, фильтры проверяются
        ENTRY_SUBMITTED,  // ордер ушёл, ждём fill
        ENTERED,          // entry filled, ведём позицию
        EXIT_SUBMITTED,   // exit ушёл
        CLOSING,          // forced retry / unwind
        CLOSED,
        ABORTED,
    };

// ════════════════════════════════════════════════════════════════════
// LIVE-исполнитель. Отдельный от paper. Использует те же config/state.
// ════════════════════════════════════════════════════════════════════
    class ArbLiveExecutor {
    public:
        using Stats = struct {
            uint64_t total_opps = 0;
            uint64_t total_executed = 0;
            uint64_t filled = 0;
            uint64_t dir_signals = 0;
            uint64_t dir_opened = 0;
            uint64_t dir_closed = 0;
            uint64_t dir_profitable = 0;
            uint64_t dir_rejected = 0;
            uint64_t dir_aborted_thin = 0;
            uint64_t dir_skipped_move = 0;
            uint64_t dir_skipped_toxic = 0;
            uint64_t dir_skipped_spread = 0;
            uint64_t dir_non_leader_signals = 0;
            double   dir_sum_pnl_bps = 0.0;
            double   dir_sum_pnl_usd = 0.0;
        };

        ArbLiveExecutor(boost::asio::io_context& ioc,
                        IOrderRouter& router,
                        const ArbConfig& cfg,
                        SharedMarketKnowledge& shared,
                        std::shared_ptr<ShardedSignalEngine> engine,
                        const std::string& pg_conn_str);

        ~ArbLiveExecutor();

        void start();
        void stop();

        // Вход из strategy (тот же сигнатурный контракт, что paper)
        void on_leader_move(const std::string& symbol,
                            int source_venue,
                            double move_bps,
                            double oracle_bid, double oracle_ask,
                            uint64_t detected_ms);

        // Коллбэк из router'а (вызывается в io_context)
        void on_order_update(const OrderUpdate& u);

        Stats get_stats() const;

    private:
        // ── life-cycle ──
        void schedule_directional_check();
        void do_directional_check();          // state machine
        void schedule_autoblock();
        void do_autoblock();

        // ── entry/exit ──
        void submit_entry(DirectionalPosition& pos, double computed_size_usd,
                          double bbo_hit_px);
        void submit_exit(DirectionalPosition& pos);
        void force_close(DirectionalPosition& pos, const std::string& reason);
        void unwind_position(DirectionalPosition& pos);

        // ── callbacks ──
        void on_entry_filled(DirectionalPosition& pos, const OrderUpdate& u);
        void on_entry_rejected(DirectionalPosition& pos, const OrderUpdate& u);
        void on_entry_partial(DirectionalPosition& pos, const OrderUpdate& u);
        void on_exit_filled(DirectionalPosition& pos, const OrderUpdate& u);
        void on_exit_partial(DirectionalPosition& pos, const OrderUpdate& u);
        void on_exit_rejected(DirectionalPosition& pos, const OrderUpdate& u);

        // ── helpers ──
        DirectionalPosition* find_pos_by_cid(const std::string& cid);
        std::string make_cid(const std::string& tag, uint64_t pos_id);

        // ── persistence (через общий db_writer_thread) ──
        void async_persist_order(const OrderUpdate& u);
        void async_persist_directional_live(DirectionalLiveRecord&& rec);
        void db_writer_loop();

        // ── filters (пока inline, потом вынесем в StrategyCore) ──
        // см. следующий шаг

    private:
        boost::asio::io_context& ioc_;
        boost::asio::steady_timer  dir_timer_;
        boost::asio::steady_timer  autoblock_timer_;

        IOrderRouter& router_;
        const ArbConfig& cfg_;
        SharedMarketKnowledge& shared_;
        std::shared_ptr<ShardedSignalEngine> engine_;

        // Per-executor state
        ExecutorState state_;

        // Positions
        std::mutex positions_mtx_;
        std::vector<DirectionalPosition> dir_positions_;
        uint64_t next_dir_id_ = 1;

        // Stats
        mutable std::mutex stats_mtx_;
        Stats stats_;

        // Persistence
        std::string pg_conn_str_;
        std::shared_ptr<pqxx::connection> conn_;
        std::mutex db_conn_mtx_;
        std::thread db_writer_thread_;
        std::atomic<bool> running_db_{false};
        std::atomic<bool> running_{false};

        // Queues
        std::mutex db_mtx_;
        std::condition_variable db_cv_;
        std::queue<OrderUpdate> order_queue_;
        std::queue<DirectionalLiveRecord> dir_queue_;
    };

} // namespace arb