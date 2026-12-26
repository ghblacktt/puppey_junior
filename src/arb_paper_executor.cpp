#include "arb_paper_executor.h"
#include "cross_venue_signal.h"
#include <iostream>
#include <iomanip>
#include <random>
#include <unordered_set>
#include "arb_paper_executor.h"


namespace {

    struct ExecutionFill {
        bool        rejected     = false;
        std::string reject_reason;
        double      fill_ratio   = 1.0;
        double      slippage_bps = 0.0;
        double      fill_px      = 0.0;
    };

// Реалистичная модель taker-исполнения.
//   bbo_px:           цена, которую бьём (ask для long, bid для short)
//   top_liq_usd:      ликвидность на топе в USD
//   order_size_usd:   желаемый размер в USD
//   direction:        +1 = бьём ask (long entry / short exit)
//                     -1 = бьём bid (short entry / long exit)
    ExecutionFill model_taker_execution(
            double bbo_px,
            double top_liq_usd,
            double order_size_usd,
            int direction,
            double base_slippage_bps,
            double max_fill_multiplier,
            double reject_prob,
            std::mt19937& rng) {

        ExecutionFill out;

        if (bbo_px <= 0.0 || top_liq_usd <= 0.0 || order_size_usd <= 0.0) {
            out.rejected = true;
            out.reject_reason = "INVALID_PARAMS";
            return out;
        }

        // 1. Reject
        std::uniform_real_distribution<double> coin(0.0, 1.0);
        if (coin(rng) < reject_prob) {
            out.rejected = true;
            out.reject_reason = "REJECTED_BY_EXCHANGE";
            return out;
        }

        // 2. Partial fill
        double max_fillable_usd = top_liq_usd * max_fill_multiplier;
        out.fill_ratio = (order_size_usd > max_fillable_usd)
                         ? max_fillable_usd / order_size_usd
                         : 1.0;

        // 3. Slippage — sqrt model: растёт с потреблённой долей топа
        double effective_size_usd = order_size_usd * out.fill_ratio;
        double size_ratio = effective_size_usd / std::max(top_liq_usd, 1.0);
        out.slippage_bps = std::min(15.0, base_slippage_bps * std::sqrt(size_ratio));

        // 4. Fill price (slippage делает цену ХУЖЕ)
        if (direction > 0) {
            // бьём ask → fill выше
            out.fill_px = bbo_px * (1.0 + out.slippage_bps / 10000.0);
        } else {
            // бьём bid → fill ниже
            out.fill_px = bbo_px * (1.0 - out.slippage_bps / 10000.0);
        }
        return out;
    }

} // namespace

ArbPaperExecutor::ArbPaperExecutor(net::io_context& ioc,
                                   const std::string& pg_conn_str,
                                   const Config& cfg)
        : ioc_(ioc),
          timer_(ioc),
          autoblock_timer_(ioc),
          pg_conn_str_(pg_conn_str),
          dir_timer_(ioc),
          cfg_(cfg),
          mm_timer_(ioc)
{
    pending_.reserve(4096);
    try {
        conn_ = std::make_shared<pqxx::connection>(pg_conn_str_);
        std::cout << "[PaperExec] PG connected\n";
    } catch (const std::exception& e) {
        std::cerr << "[PaperExec] PG connect failed: " << e.what() << "\n";
    }
}

void ArbPaperExecutor::start() {
    running_ = true;

    // ── Load blacklist (mutex для безопасности, хотя threads ещё не стартовали)
    {
        std::lock_guard<std::mutex> lk(db_conn_mtx_);
        ensure_connection_locked();
        if (conn_ && conn_->is_open()) {
            try {
                pqxx::work txn(*conn_);
                auto r = txn.exec("SELECT symbol FROM mm_arb_symbol_blacklist");
                std::lock_guard lk2(mtx_);     // FIX
                for (auto row : r) {
                    blacklist_.insert(row["symbol"].as<std::string>());
                }
                txn.commit();
                std::cout << "[PaperExec] blacklist loaded: " << blacklist_.size() << " symbols\n";
            } catch (const std::exception& e) {
                std::cerr << "[PaperExec] blacklist load failed: " << e.what() << "\n";
            }
        }
    }

    load_slippage_profiles();
    std::cout << "[PaperExec] slippage profiles loaded for "
              << cfg_.symbol_slippage_profile.size() << " symbols\n";

    running_db_ = true;
    db_writer_thread_ = std::thread(&ArbPaperExecutor::db_writer_loop, this);
    if (cfg_.mm_enabled) mm_start();
    schedule_tick();
    schedule_directional_check();
    schedule_autoblock();   // ← если раньше этого не было — теперь autoblock активен
    std::cout << "[PaperExec] started\n";
}

void ArbPaperExecutor::stop() {
    running_ = false;
    timer_.cancel();
    autoblock_timer_.cancel();
    dir_timer_.cancel();

    running_db_ = false;
    db_cv_.notify_all();
    if (db_writer_thread_.joinable()) {
        db_writer_thread_.join();
    }
    mm_stop();

    std::cout << "[PaperExec] stopped (DB writer finished)\n";
}

void ArbPaperExecutor::on_opportunity(const ArbLogger::Opportunity& opp) {
    auto t0 = std::chrono::steady_clock::now();

    if (opp.spread_bps < 30.0) return;
    if (opp.is_persistent) return;
    {
        std::lock_guard lk(mtx_);
        if (blacklist_.count(opp.symbol)) {
            stats_.dir_skipped_net++;  // переиспользуем счётчик «отфильтровано»
            return;
        }
    }
    // ═══ NEW: заменяем duration_ms < 20 на fresh_duration ═══
    const uint64_t leader_limit   = (opp.leader_venue   == "bingx") ? 300 : 100;
    const uint64_t follower_limit = (opp.follower_venue == "bingx") ? 300 : 100;

    if (opp.leader_age_ms > leader_limit ||
        opp.follower_age_ms > follower_limit) {
        return;
    }

    const uint64_t now = std::chrono::duration_cast<std::chrono::milliseconds>(
            std::chrono::system_clock::now().time_since_epoch()).count();

    // ═══ Построение PendingExec — вне лока ═══
    thread_local std::mt19937 latency_rng{std::random_device{}()};
    std::lognormal_distribution<double> latency_dist(
            std::log(cfg_.execution_latency_ms), 0.5);
    uint64_t actual_latency = static_cast<uint64_t>(latency_dist(latency_rng));

    PendingExec pe;
    pe.symbol           = opp.symbol;
    pe.direction        = opp.direction;
    pe.detected_ms      = opp.detected_ms;
    pe.exec_at_ms       = opp.detected_ms + actual_latency;
    pe.spread_at_detect = opp.spread_bps;
    pe.leader_venue     = opp.leader_venue;
    pe.follower_venue   = opp.follower_venue;
    pe.is_suspicious    = false;

    // ═══ Один лок, один push, один инкремент ═══
    {
        std::lock_guard lk(mtx_);
        auto it = last_signal_time_ms_.find(opp.symbol);
        if (it != last_signal_time_ms_.end() && now - it->second < 500) {
            return;
        }
        last_signal_time_ms_[opp.symbol] = now;
        pending_.push_back(pe);
        stats_.total_opps++;
    }

    auto dt = std::chrono::duration_cast<std::chrono::milliseconds>(
            std::chrono::steady_clock::now() - t0).count();
    if (dt > 50) {
        std::cerr << "[SLOW-OPP] on_opportunity took " << dt
                  << "ms for " << opp.symbol << "\n";
    }
}

void ArbPaperExecutor::schedule_tick() {
    timer_.expires_after(std::chrono::microseconds(50));
    timer_.async_wait([this](boost::system::error_code ec) {
        if (ec || !running_) return;
        static std::atomic<uint64_t> last_tick_ms{0}, tick_count{0};
        uint64_t n = tick_count.fetch_add(1, std::memory_order_relaxed) + 1;
        if (n % 200 == 0) {   // каждые ~10 сек
            const uint64_t now = std::chrono::duration_cast<std::chrono::milliseconds>(
                    std::chrono::system_clock::now().time_since_epoch()).count();
            uint64_t prev = last_tick_ms.exchange(now);
            if (prev != 0 && now - prev > 500) {
                std::cerr << "[TICK-GAP] " << (now - prev) << "ms since last tick\n";
            }
            last_tick_ms.store(now);
        }
        try {
            tick();
        } catch (const std::exception& e) {
            std::cerr << "[TICK-EXC] " << e.what() << "\n";
        }
        schedule_tick();
    });
}

void ArbPaperExecutor::tick() {
    // Убрал дублирующее объявление now, оно уже есть в начале функции
    const uint64_t now = std::chrono::duration_cast<std::chrono::milliseconds>(
            std::chrono::system_clock::now().time_since_epoch()).count();

    std::vector<PendingExec> ready;
    {
        std::lock_guard lk(mtx_);
        if (pending_.empty()) return;
        auto it = pending_.begin();
        while (it != pending_.end()) {
            if (now >= it->exec_at_ms) {
                ready.push_back(*it);
                it = pending_.erase(it);
            } else {
                ++it;
            }
        }
    }

    // Инициализируем RNG один раз на поток, а не в цикле
    thread_local std::mt19937 rng{std::random_device{}()};
    std::uniform_real_distribution<double> dist(0.0, 1.0);

    for (const auto& pe : ready) {
        // ═══ 1. Дедупликация с Hysteresis ═══
        {
            std::lock_guard lk(mtx_);
            auto it_time = last_signal_time_ms_.find(pe.symbol);
            auto it_spread = last_signal_spread_.find(pe.symbol);
            if (it_time != last_signal_time_ms_.end() && it_spread != last_signal_spread_.end()) {
                uint64_t time_passed = now - it_time->second;
                double spread_diff = std::abs(pe.spread_at_detect - it_spread->second);
                if (time_passed < 200) { /* skip */ continue; }
                if (time_passed < 1000 && spread_diff < 5.0) { /* skip */ continue; }
            }
            last_signal_time_ms_[pe.symbol] = now;
            last_signal_spread_[pe.symbol] = pe.spread_at_detect;
        }
        // ═══════════════════════════════════

        // ═══ 2. Переменные состояния ═══
        double realized_pnl = 0.0;
        bool filled = false;
        double spread_at_exec = 0.0;
        double available_liquidity_usd = 0.0;
        double spread_expansion_bps = 0.0;
        bool hedge_failed = false;
        std::string reject_reason = "";
        double computed_size = 0.0;   // NEW: hoisted so it's available for persist
        double pnl_scale     = 1.0;

        auto* shard = sharded_engine_->get_shard_for_symbol(pe.symbol);
        auto venue_age = [](const std::string& v) -> uint64_t {
            if (v == "bingx")   return 150;
            if (v == "bitunix") return 150;
            return 100;
        };
        auto check = shard->get_spread_with_freshness(
                pe.symbol, pe.direction, pe.exec_at_ms,
                venue_age(pe.leader_venue), venue_age(pe.follower_venue),
                pe.leader_venue, pe.follower_venue);

        if (!check.valid) {
            reject_reason = "STALE_DATA";

            // Логируем только если возраст реально > предела
            uint64_t leader_lim = venue_age(pe.leader_venue);
            uint64_t follower_lim = venue_age(pe.follower_venue);
            if (check.leader_age_ms > leader_lim)
                std::cerr << "[STALE-LEADER] " << pe.symbol << " venue=" << pe.leader_venue
                          << " age=" << check.leader_age_ms << "ms limit=" << leader_lim << "\n";
            if (check.follower_age_ms > follower_lim)
                std::cerr << "[STALE-FOLLOWER] " << pe.symbol << " venue=" << pe.follower_venue
                          << " age=" << check.follower_age_ms << "ms limit=" << follower_lim << "\n";
        } else {
            spread_at_exec = check.spread_bps;
            spread_expansion_bps = spread_at_exec - pe.spread_at_detect;

            double mid_price = (check.mid_price > 0.0) ? check.mid_price : 1.0;
            double top_level_liquidity_usd = std::min(check.bid_size, check.ask_size) * mid_price;
            available_liquidity_usd = top_level_liquidity_usd * 0.25;

            computed_size = std::min(cfg_.arb_max_order_usd,
                                     available_liquidity_usd * cfg_.arb_top_liq_safety);

            // --- Расчет проскальзывания (Market Impact Model) ---
            double safe_liquidity = std::max(available_liquidity_usd, 1.0);
            double impact_ratio = computed_size / safe_liquidity;
            double dynamic_slippage_bps = cfg_.default_slippage_bps * std::sqrt(impact_ratio);

            if (impact_ratio > 1.0) {
                dynamic_slippage_bps += 15.0 * (impact_ratio - 1.0);
            }

            double historical_slip = cfg_.default_slippage_bps;
            auto it_slip = cfg_.symbol_slippage_profile.find(pe.symbol);
            if (it_slip != cfg_.symbol_slippage_profile.end()) {
                historical_slip = it_slip->second;
            }

            double follower_venue_slip = 3.5;
            auto venue_it = cfg_.venue_slippage.find(pe.follower_venue);
            if (venue_it != cfg_.venue_slippage.end()) {
                follower_venue_slip = venue_it->second;
            }

            double leader_venue_slip = cfg_.leader_slippage_bps;
            double final_slippage_bps = std::max(dynamic_slippage_bps, historical_slip)
                                        + follower_venue_slip
                                        + leader_venue_slip;

            std::uniform_real_distribution<double> coin(0.0, 1.0);
// NB: первичный фильтр on_opportunity — spread >= 30 bps.
// min_executable_spread = fee(22) + final_slippage(~12-15) + 2 ≈ 36-39 bps.
// Сигналы 30-39 bps проходят on_opportunity, но отбрасываются как SPREAD_TOO_TIGHT.
// Это намеренно: первичный фильтр — быстрый, точный — после расчёта slippage.
// Если хочешь убрать «мёртвую зону» — подними первичный порог до 35.
            double min_executable_spread = cfg_.fee_bps + final_slippage_bps + 2.0;
            if (computed_size < cfg_.arb_min_order_usd) {
                filled = false;
                reject_reason = "SIZE_TOO_SMALL";
                std::cout << "[SKIP-SIZE] " << pe.symbol
                          << " | computed=$" << computed_size
                          << " < min=$" << cfg_.arb_min_order_usd
                          << " (liq=$" << available_liquidity_usd << ")\n";
            }
            else if (available_liquidity_usd < computed_size * 0.5) {
                filled = false;
                reject_reason = "LIQUIDITY_TOO_LOW";
                std::cout << "[SKIP-LIQ] " << pe.symbol
                          << " | liq=$" << available_liquidity_usd
                          << " order=$" << computed_size
                          << " ratio=" << (available_liquidity_usd / computed_size)
                          << " spread=" << spread_at_exec << "\n";
            } else if (spread_at_exec > pe.spread_at_detect * 1.5) {
                filled = false;
                reject_reason = "TOXIC_FLOW";
                std::cout << "[SKIP-TOXIC] " << pe.symbol << " spread expanded from "
                          << pe.spread_at_detect << " to " << spread_at_exec << "\n";
            }
            else if (spread_at_exec < min_executable_spread) {
                filled = false;
                reject_reason = "SPREAD_TOO_TIGHT";
                std::cout << "[SKIP-SPREAD] " << pe.symbol << " | exec=" << spread_at_exec
                          << " < min_req=" << min_executable_spread << " (liquidity=$" << available_liquidity_usd << ")\n";
            } else {

                // ═══ PAST ALL FILTERS — now check fill probability ═══
// FIX: формула available/(size*3) при safety=0.70 давала fill_prob ~0.38
// (62% валидных сигналов отбрасывалось). Заменили на линейную модель:
// 30% топа → ~0.70, 70% топа → ~0.55.
                double size_frac = computed_size / std::max(available_liquidity_usd, 1.0);
                double base_fill_prob = std::max(0.0, 1.0 - 0.6 * size_frac);
                double hft_loss = (spread_at_exec < 35.0) ? 0.15 : 0.05;   // было 0.20/0.05
                double fill_prob = base_fill_prob * (1.0 - hft_loss);

                // HFT competition — зависит от ширины спреда
                fill_prob *= (1.0 - hft_loss);

                if (coin(rng) > fill_prob) {
                    filled = false;
                    reject_reason = "NOT_FILLED";
                } else {
                    // ═══ ЧЕСТНЫЙ РАСЧЁТ PnL ═══
                    double effective_edge = spread_at_exec - cfg_.fee_bps - final_slippage_bps;
                    double total_penalty = 0.0;
                    pnl_scale = 1.0;

                    if (spread_at_exec > 35.0) {
                        total_penalty += (spread_at_exec - 35.0) * 0.5;
                    }
                    if (available_liquidity_usd < computed_size * 2.0) {
                        pnl_scale = std::min(1.0, available_liquidity_usd / (computed_size * 2.0));
                    }

                    double legging_slippage_bps = 1.5;
                    double time_penalty_bps = 0.0;
                    if (spread_expansion_bps > 5.0) {
                        time_penalty_bps = std::min((spread_expansion_bps - 5.0) * 0.5, 10.0);
                    }

                    // ═══ БАЗОВЫЙ PnL ═══
                    realized_pnl =
                            (effective_edge - total_penalty - legging_slippage_bps - time_penalty_bps) * pnl_scale;

                    double leg_skew_bps = 0.0;
                    if (pe.leader_venue == "okx" || pe.follower_venue == "okx") leg_skew_bps = 0.5;
                    if (pe.leader_venue == "bingx" || pe.follower_venue == "bingx") leg_skew_bps = 1.0;
                    realized_pnl -= leg_skew_bps;

                    filled = true;

                    // ═══ HEDGE FAILURE ═══
                    if (dist(rng) < cfg_.hedge_fail_pct) {   // теперь 0.02
                        hedge_failed = true;
                        // FIX: было -(spread_at_exec + 20.0). Реалистично: теряем половину
                        // спреда (закрываем заполненную ногу) + slippage ~10 bps.
                        realized_pnl = -(spread_at_exec * 0.5 + 10.0);
                        reject_reason = "HEDGE_FAILED";
                    }
                }
            }
        }

//        if (pe.is_suspicious && filled) {
//            std::lock_guard<std::mutex> lock(tracker_mtx_);
//            symbol_suspicious_tracker_[pe.symbol].add_result(realized_pnl);
//
//            // Опционально: лог для отладки, чтобы видеть, как меняется статистика
//            const auto& tracker = symbol_suspicious_tracker_[pe.symbol];
//            if (tracker.recent_pnls.size() % 5 == 0) { // Логируем каждые 5 сделок
//                // (Можно добавить расчет win rate здесь для вывода в консоль)
//            }
//        }
        auto t0 = std::chrono::steady_clock::now();
        // ═══ 4. Persist и статистика ═══

        {
            PaperRecord record;
            record.symbol = pe.symbol;
            record.direction = pe.direction;
            record.detected_ms = pe.detected_ms;
            record.exec_at_ms = pe.exec_at_ms;
            record.latency_ms = cfg_.execution_latency_ms;
            record.spread_at_detect = pe.spread_at_detect;
            record.spread_at_exec = spread_at_exec;
            record.realized_pnl = realized_pnl;
            record.filled = filled;
            record.available_liquidity_usd = available_liquidity_usd;
            record.spread_expansion_bps = spread_expansion_bps;
            record.hedge_failed = hedge_failed;
            record.reject_reason = reject_reason;
            record.leader_venue = pe.leader_venue;
            record.follower_venue = pe.follower_venue;
            record.order_size_usd = computed_size;
            record.filled_usd     = filled ? computed_size : 0.0;
            record.fill_ratio     = (computed_size > 0.0) ? (record.filled_usd / computed_size) : 0.0;
            async_persist(std::move(record));  // Мгновенно, без блокировки!
        }

        auto t1 = std::chrono::steady_clock::now();
        auto us = std::chrono::duration_cast<std::chrono::microseconds>(t1 - t0).count();
        if (us > 1000) {
            std::cerr << "[PERF-DB] persist took " << us << "us\n";
        }
        std::lock_guard lk(mtx_);
        stats_.total_executed++;
        if (check.valid) stats_.sum_spread_exec += spread_at_exec;

        if (filled) {
            stats_.filled++;
            stats_.sum_pnl_bps += realized_pnl;
            if (realized_pnl > 0) stats_.profitable++;
        }
    }
}

void ArbPaperExecutor::persist(
        const std::string& symbol, int direction,
        uint64_t detected_ms, uint64_t executed_ms,
        uint64_t latency_ms,
        double spread_at_detect, double spread_at_exec,
        double realized_pnl, bool filled,
        double liquidity_usd, double slippage_bps,
        bool hedge_fail, const std::string& reason,
        std::string leader_venue, std::string follower_venue,
        double order_size_usd, double filled_usd, double fill_ratio) {

    std::lock_guard<std::mutex> lk(db_conn_mtx_);
    ensure_connection_locked();
    if (!conn_ || !conn_->is_open()) return;

    try {
        pqxx::work txn(*conn_);
        txn.exec(
                "INSERT INTO mm_arb_paper_execution "
                "(symbol, direction, detected_ms, executed_ms, execution_latency_ms, "
                " spread_at_detect, spread_at_exec, fee_bps, realized_pnl_bps, filled, "
                " liquidity_usd, calculated_slippage_bps, hedge_failed, reject_reason, "
                " leader_venue, follower_venue, "
                " order_size_usd, filled_usd, fill_ratio) "
                "VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10, $11,$12,$13,$14,$15,$16, "
                "        $17,$18,$19)",
                pqxx::params{
                        symbol, direction, (long)detected_ms, (long)executed_ms,
                        (int)latency_ms, spread_at_detect, spread_at_exec,
                        cfg_.fee_bps, realized_pnl, filled,
                        liquidity_usd, slippage_bps, hedge_fail, reason,
                        leader_venue, follower_venue,
                        order_size_usd, filled_usd, fill_ratio
                });
        txn.commit();
    } catch (const pqxx::broken_connection& e) {
        std::cerr << "[PaperExec] persist broken conn: " << e.what() << "\n";
        try { if (conn_) conn_->close(); } catch (...) {}
    } catch (const std::exception& e) {
        std::cerr << "[PaperExec] persist error: " << e.what() << "\n";
    }
}

void ArbPaperExecutor::do_autoblock() {
    std::lock_guard<std::mutex> lk(db_conn_mtx_);
    ensure_connection_locked();
    if (!conn_ || !conn_->is_open()) {
        std::cerr << "[PaperExec] autoblock: PG unavailable\n";
        return;
    }
    try {
        pqxx::work txn(*conn_);
        auto r = txn.exec(
                "INSERT INTO mm_arb_symbol_blacklist (symbol, reason) "
                "SELECT symbol, 'auto: n=' || COUNT(*) || ' avg=' || ROUND(AVG(realized_pnl_bps)::numeric, 2) "
                "FROM mm_arb_directional_paper "
                "WHERE created_at > NOW() - INTERVAL '24 hours' "
                "GROUP BY symbol "
                "HAVING COUNT(*) >= 30 AND AVG(realized_pnl_bps) < -0.5 "
                "ON CONFLICT (symbol) DO NOTHING "
                "RETURNING symbol");
        txn.commit();

        int added = 0;
        for (auto row : r) {
            std::string sym = row["symbol"].as<std::string>();
            {
                std::lock_guard lk(mtx_);          // FIX: было без лока
                blacklist_.insert(sym);
            }
            added++;
            std::cout << "[PaperExec] AUTO-BLACKLIST: " << sym << "\n";
        }
        if (added > 0) {
            std::cout << "[PaperExec] auto-blocked " << added << " symbols\n";
        }
    } catch (const pqxx::broken_connection& e) {
        std::cerr << "[PaperExec] autoblock broken conn: " << e.what() << "\n";
        try { if (conn_) conn_->close(); } catch (...) {}
    } catch (const std::exception& e) {
        std::cerr << "[PaperExec] autoblock failed: " << e.what() << "\n";
    }
}

void ArbPaperExecutor::load_slippage_profiles() {
    std::lock_guard<std::mutex> lk(db_conn_mtx_);
    ensure_connection_locked();
    if (!conn_ || !conn_->is_open()) return;
    try {
        pqxx::work txn(*conn_);
        auto r = txn.exec(
                "SELECT symbol, ROUND(AVG(GREATEST(0.0, (spread_at_detect - spread_at_exec) - fee_bps))::numeric, 2) as avg_slip "
                "FROM mm_arb_paper_execution "
                "WHERE filled = true AND created_at > NOW() - INTERVAL '24 hours' "
                "GROUP BY symbol");
        for (auto row : r) {
            std::string sym = row["symbol"].as<std::string>();
            double slip = cfg_.default_slippage_bps;
            if (!row["avg_slip"].is_null()) slip = row["avg_slip"].as<double>();
            cfg_.symbol_slippage_profile[sym] = slip;
        }
        txn.commit();
    } catch (const std::exception& e) {
        std::cerr << "[PaperExec] load_slippage_profiles failed: " << e.what() << "\n";
    }
}

ArbPaperExecutor::Stats ArbPaperExecutor::get_stats() const {
    std::lock_guard lk(mtx_);
    return stats_;
}

// ============================================================
// Directional mode — Binance move → follower momentum
// ============================================================
namespace {
    const char* venue_id_to_name(int id) {
        switch (id) {
            case 0: return "binance";
            case 1: return "bybit";
            case 2: return "bitunix";
            case 3: return "okx";
            case 4: return "bingx";
            case 5: return "htx";
            default: return nullptr;
        }
    }
}

void ArbPaperExecutor::on_leader_move(
        const std::string& symbol,
        int source_venue,
        double move_bps,
        double oracle_bid, double oracle_ask,
        uint64_t detected_ms) {
    auto t0 = std::chrono::steady_clock::now();
    const uint64_t now = std::chrono::duration_cast<std::chrono::milliseconds>(
            std::chrono::system_clock::now().time_since_epoch()).count();
    static std::atomic<uint64_t> s_no_cands{0};
    static std::atomic<uint64_t> s_small_move{0};
    static std::atomic<uint64_t> s_no_lag{0};        // lag < 0
    static std::atomic<uint64_t> s_spread_wide{0};   // f_spread > 80
    static std::atomic<uint64_t> s_lag_huge{0};      // lag > 150
    static std::atomic<uint64_t> s_lag_to_move{0};   // lag/move > 0.95
    static std::atomic<uint64_t> s_drift{0};
    static std::atomic<uint64_t> s_tox{0};
    static std::atomic<uint64_t> s_ev{0};
    static std::atomic<uint64_t> s_open_pos{0};
    static std::atomic<uint64_t> s_no_bbo{0};
    static std::atomic<uint64_t> s_thin{0};
    static std::atomic<uint64_t> s_cooldown{0};
    static std::atomic<uint64_t> s_candidates_total{0};
    static std::atomic<uint64_t> s_paused{0};
    static std::atomic<uint64_t> s_blacklisted{0};
    static std::atomic<uint64_t> s_toxic_pause{0};
    static std::atomic<uint64_t> s_not_leader{0};
    if (!running_) return;
    static std::atomic<uint64_t> last_diag_ms{0};
    static std::atomic<uint64_t> calls{0};
    calls.fetch_add(1, std::memory_order_relaxed);
    uint64_t ld = last_diag_ms.load(std::memory_order_relaxed);
    uint64_t pause_until = strategy_pause_until_ms_.load(std::memory_order_relaxed);
    if (now - ld >= 60'000 && last_diag_ms.compare_exchange_strong(ld, now)) {
        uint64_t n = calls.exchange(0, std::memory_order_relaxed);
        std::cerr << "[DIR-DIAG-60s] calls=" << n
                  << " | small_move=" << s_small_move.exchange(0)
                  << " blacklist=" << s_blacklisted.exchange(0)
                  << " paused=" << s_paused.exchange(0)
                  << " toxic_pause=" << s_toxic_pause.exchange(0)
                  << " no_lag=" << s_no_lag.exchange(0)
                  << " spread_wide=" << s_spread_wide.exchange(0)
                  << " lag_huge=" << s_lag_huge.exchange(0)
                  << " lag_to_move=" << s_lag_to_move.exchange(0)
                  << " drift=" << s_drift.exchange(0)
                  << " tox=" << s_tox.exchange(0)
                  << " ev=" << s_ev.exchange(0)
                  << " thin=" << s_thin.exchange(0)
                  << " no_bbo=" << s_no_bbo.exchange(0)
                  << " open_pos=" << s_open_pos.exchange(0)
                  << " passed=" << s_candidates_total.exchange(0)
                  << " cooldown=" << s_cooldown.exchange(0)
                                  << " toxic_skip=" << stats_.dir_skipped_toxic
                                  << " non_leader=" << stats_.dir_non_leader_signals
                << " not_leader=" << s_not_leader.exchange(0)
                  << " | p25=" << toxic_tracker_.get_p25()
                << " pause_until_delta_ms="
                << (pause_until > now ? (int64_t)(pause_until - now) : 0)
                << "\n";
    }
    // 1. Post-Loss Blacklist
// FIX: symbol_blacklist_until_ читался без лока (shard thread) и писался
// под mtx_ в do_directional_check (io_context) → data race.
    bool is_blacklisted = false;
    {
        std::lock_guard lk(mtx_);
        auto it_bl = symbol_blacklist_until_.find(symbol);
        if (it_bl != symbol_blacklist_until_.end() && now < it_bl->second) {
            is_blacklisted = true;
        }
    }
    if (is_blacklisted) {
        s_blacklisted.fetch_add(1, std::memory_order_relaxed);
        return;
    }
    // 2. Global Toxic Circuit Breaker
//    if (now < strategy_pause_until_ms_) {
//        s_paused.fetch_add(1, std::memory_order_relaxed);
//        return;
//    }
//    double p25 = toxic_tracker_.get_p25();
//    if (toxic_tracker_.markout_100ms_bps.size() >= 10 && p25 < -25.0) {
//        strategy_pause_until_ms_ = now + 30000;
//        s_toxic_pause.fetch_add(1, std::memory_order_relaxed);
//        std::cerr << "[LEADLAG-PAUSE] Toxic flow! p25=" << p25 << " bps. Pausing 30s.\n";
//        return;
//    }

    // 3. Базовый фильтр по величине хода лидера
    if (std::abs(move_bps) < cfg_.dir_min_net_move_bps) {
        s_small_move.fetch_add(1, std::memory_order_relaxed);   // ← ФИКС: используем s_small_move
        {
            std::lock_guard lk(mtx_);
            stats_.dir_skipped_move++;
        }
        return;
    }

    if (!sharded_engine_) return;

    // ═══ 4. Определяем имя лидера ═══
    const char* source_name = venue_id_to_name(source_venue);
    if (source_name == nullptr) {
        std::cerr << "[DIR] unknown source_venue=" << source_venue << "\n";
        return;
    }

//  leader check ═══
// Если source_venue != подтверждённый лидер → сигнал слабый (lag схлопнулся).
// Не skip полностью — вместо этого применяем более строгие фильтры
// (передаётся через pos.strict_mult).
    double strict_mult = 1.0;
    if (sharded_engine_) {
        auto* shard = sharded_engine_->get_shard_for_symbol(symbol);
        if (shard) {
            auto [leader_venue, confidence] = shard->get_leader_by_symbol(symbol);
            if (leader_venue >= 0 && leader_venue != source_venue) {
                strict_mult = cfg_.leader_non_leader_lag_mult;
                s_not_leader.fetch_add(1, std::memory_order_relaxed);
                std::lock_guard lk(mtx_);
                stats_.dir_non_leader_signals++;
            }
        }
    }

    // ═══ 5. Кандидаты на follower — все исполняемые, кроме лидера ═══
    // ВАЖНО: binance НЕ follower (только oracle), bitunix — по флагу.
    static const std::vector<std::string> kAllExecutable = {
            "bybit", "okx", "bingx", "htx"  // добавить "bitunix" если включён
    };

    const double oracle_mid = (oracle_bid + oracle_ask) / 2.0;
    const int direction = (move_bps > 0) ? +1 : -1;

    // ═══ 6. Перебираем всех кандидатов, собираем прошедших фильтры ═══
    struct Cand {
        std::string follower;
        double follower_mid;
        double follower_spread_bps;
        double actual_lag_bps;
        double theoretical_entry_px;
        double expected_value_bps;
    };
    std::vector<Cand> cands;

    for (const auto& follower : kAllExecutable) {
        // Пропускаем, если follower == лидер (нельзя торговать против самого себя)
        if (follower == source_name) continue;

        // Пропускаем символы, где у нас уже есть открытая позиция на этого follower
        {
            std::lock_guard lk(mtx_);
            bool already_open = false;
            for (const auto& p : dir_positions_) {
                if (p.symbol == symbol && p.follower_venue == follower) {
                    already_open = true; break;
                }
            }
            if (already_open) continue;
        }

        // Получаем BBO follower'а
        auto bbo = sharded_engine_->get_venue_bbo_full(symbol, follower.c_str());
        const double fb = bbo.bid;
        const double fa = bbo.ask;
        if (fb <= 0.0 || fa <= 0.0) { s_no_bbo.fetch_add(1, std::memory_order_relaxed); continue; }

        const double bid_liq_usd = bbo.bid_size * bbo.bid;
        const double ask_liq_usd = bbo.ask_size * bbo.ask;
        const double top_liq_usd = std::min(bid_liq_usd, ask_liq_usd);

// Absolute sanity floor
        if (top_liq_usd < cfg_.dir_min_top_liq_usd) { s_thin.fetch_add(1, std::memory_order_relaxed); continue; }

// Compute what size we could trade at this top
        const double computed_size = std::min(cfg_.dir_max_order_usd,
                                              top_liq_usd * cfg_.dir_top_liq_safety);
        if (computed_size < cfg_.dir_min_order_usd) { s_thin.fetch_add(1, std::memory_order_relaxed); continue; }

        const double f_mid = (fa + fb) / 2.0;
        const double f_spread_bps = (fa - fb) / f_mid * 10000.0;
        const double theo_entry = (direction > 0) ? fa : fb;

        // Лаг follower'а относительно лидера
        const double lag_bps = (direction > 0)
                               ? (oracle_mid - theo_entry) / theo_entry * 10000.0
                               : (theo_entry - oracle_mid) / oracle_mid * 10000.0;

        // ─── Фильтры для этого кандидата ───
//        if (lag_bps < 0.0) { s_no_lag.fetch_add(1, std::memory_order_relaxed); continue; }
        if (f_spread_bps > 80.0) { s_spread_wide.fetch_add(1, std::memory_order_relaxed); continue; }
        if (lag_bps > 150.0) { s_lag_huge.fetch_add(1, std::memory_order_relaxed); continue; }
        const double lag_to_move = lag_bps / std::abs(move_bps);
        if (lag_to_move > 0.98) { s_lag_to_move.fetch_add(1, std::memory_order_relaxed); continue; }

        // Drift filter
        double sigma_bps = sharded_engine_->get_current_sigma_bps(symbol);
        double max_allowed_drift = std::max(200.0, 10.0 * sigma_bps);
        if (std::abs(move_bps) > max_allowed_drift) { s_drift.fetch_add(1, std::memory_order_relaxed); continue; }

        // Toxicity / OFI filter — встречный ветер
        double tox = sharded_engine_->get_follower_toxicity(symbol, follower.c_str());
        double ofi = sharded_engine_->get_follower_ofi(symbol, follower.c_str());
        if (direction > 0 && (tox > 0.65 || ofi < -0.3)) { s_tox.fetch_add(1, std::memory_order_relaxed); continue; }
        if (direction < 0 && (tox > 0.65 || ofi >  0.3)) { s_tox.fetch_add(1, std::memory_order_relaxed); continue; }

        // EV
        double expected_capture = std::clamp(
                lag_bps * 0.85 / (f_spread_bps + 8.0), 0.0, 0.95);
        double gross = lag_bps * expected_capture;
        double size_ratio_est = computed_size / std::max(top_liq_usd, 1.0);
        double entry_slip_est = cfg_.dir_entry_slippage_base_bps * std::sqrt(size_ratio_est);
        double exit_slip_est  = cfg_.dir_exit_slippage_base_bps  * std::sqrt(size_ratio_est);
        double cost = cfg_.dir_fee_bps + f_spread_bps + entry_slip_est + exit_slip_est;
        double ev = gross - cost;
        if (ev < 0.0) { s_ev.fetch_add(1, std::memory_order_relaxed); continue; }
        s_candidates_total.fetch_add(1, std::memory_order_relaxed);
        cands.push_back({follower, f_mid, f_spread_bps, lag_bps, theo_entry, ev});
    }

    if (cands.empty()) {
        // Ни один follower не прошёл фильтры — просто выходим
        // (счётчики уже инкрементированы в цикле выше)
        return;
    }

    // ═══ 7. Выбираем ЛУЧШЕГО по EV ═══
    auto best_it = std::max_element(cands.begin(), cands.end(),
                                    [](const Cand& a, const Cand& b) { return a.expected_value_bps < b.expected_value_bps; });
    const Cand& best = *best_it;

    // ═══ 8. Per-(symbol, follower) cooldown ═══
    {
        std::lock_guard lk(mtx_);
        auto key = symbol + ":" + best.follower;
        auto it_t = last_dir_trade_time_ms_.find(key);
        if (it_t != last_dir_trade_time_ms_.end() && now - it_t->second < 2000) {
            s_cooldown.fetch_add(1, std::memory_order_relaxed);
            stats_.dir_skipped_spread++; return;
        }
        last_dir_trade_time_ms_[key] = now;
    }

    // ═══ 9. Открываем позицию ═══
    DirectionalPosition pos;
    pos.id = next_dir_id_++;
    pos.symbol = symbol;
    pos.direction = direction;
    pos.follower_venue = best.follower;                // ← ДИНАМИЧЕСКИЙ
    pos.source_venue_name = source_name;               // ← ФИКС БАГА
    pos.oracle_mid_entry = oracle_mid;
    pos.spread_at_entry_bps = best.actual_lag_bps;
    pos.move_bps = move_bps;
    pos.detected_ms = detected_ms;
    pos.strict_mult = strict_mult;
// Lognormal jitter вокруг среднего. Медиана = dir_entry_latency_ms.
    thread_local std::mt19937 lat_rng{std::random_device{}()};
    std::lognormal_distribution<double> lat_dist(
            std::log(std::max(1.0, static_cast<double>(cfg_.dir_entry_latency_ms))),
            cfg_.dir_latency_sigma);
    uint64_t entry_latency_ms =
            std::max<uint64_t>(1, (uint64_t)lat_dist(lat_rng));
    {
        std::uniform_real_distribution<double> coin_out(0.0, 1.0);
        if (coin_out(lat_rng) < cfg_.dir_outlier_prob) {
            entry_latency_ms += cfg_.dir_outlier_extra_ms;
        }
    }
    pos.entry_ms = detected_ms + entry_latency_ms;
    pos.expected_exit_ms = pos.entry_ms + cfg_.dir_exit_timeout_ms;
    pos.entry_follower_spread_bps = best.follower_spread_bps;
    pos.markouts.entry_mid = best.follower_mid;
    pos.initial_lag_bps = best.actual_lag_bps;

    {
        std::lock_guard lk(mtx_);
        dir_positions_.push_back(pos);
        stats_.dir_signals++;
        stats_.dir_opened++;
    }

    auto dt = std::chrono::duration_cast<std::chrono::microseconds>(
            std::chrono::steady_clock::now() - t0).count();
    if (dt > 200) std::cerr << "[SLOW-LEADER] " << dt << "us " << symbol << "\n";

    std::cout << "[DIR-OPEN] " << symbol
              << " leader=" << source_name
              << " follower=" << best.follower
              << " dir=" << direction
              << " | move=" << move_bps
              << " | lag=" << best.actual_lag_bps
              << " | EV=" << best.expected_value_bps << " bps\n";
}

void ArbPaperExecutor::schedule_directional_check() {
    dir_timer_.expires_after(std::chrono::microseconds(50));
    dir_timer_.async_wait([this](boost::system::error_code ec) {
        if (ec || !running_) return;
        try {
            do_directional_check();
        } catch (const std::exception &e) {
            std::cerr << "[DIR-CHECK-EXCEPTION] " << e.what() << "\n";
        } catch (...) {
            std::cerr << "[DIR-CHECK-EXCEPTION] unknown\n";
        }
        schedule_directional_check();
    });
}

void ArbPaperExecutor::do_directional_check() {
    const uint64_t now = std::chrono::duration_cast<std::chrono::milliseconds>(
            std::chrono::system_clock::now().time_since_epoch()).count();

    std::vector<std::pair<DirectionalPosition, std::pair<double, std::string>>> exit_info;
    static std::atomic<uint64_t> ticks{0};
    static std::atomic<uint64_t> last_ms{0};
    ticks.fetch_add(1, std::memory_order_relaxed);
    uint64_t lm = last_ms.load(std::memory_order_relaxed);
    if (now - lm >= 5000 && last_ms.compare_exchange_strong(lm, now)) {
        std::cerr << "[DIR-CHECK-RATE] " << (ticks.exchange(0) / 5.0) << " ticks/s\n";
    }
    {
        std::lock_guard lk(mtx_);

        // FIX: глобальный kill-check вынесен из цикла по позициям — теперь
        // срабатывает даже когда мы flat (раньше пропускался, если dir_positions_ пуст).
        while (!recent_pnls_.empty() &&
               now - recent_pnls_.front().first > cfg_.dir_global_kill_window_ms) {
            recent_pnls_.pop_front();
        }
        double recent_sum = 0.0;
        for (const auto& p : recent_pnls_) {
            recent_sum += p.second;
        }

        if (recent_pnls_.size() >= 3 && recent_sum < cfg_.dir_global_kill_bps) {
            strategy_pause_until_ms_.store(now + cfg_.dir_global_kill_pause_ms,
                                           std::memory_order_relaxed);
            std::cerr << "[DIR-GLOBAL-KILL] sum=" << recent_sum
                      << " bps over " << recent_pnls_.size() << " trades — pause "
                      << (cfg_.dir_global_kill_pause_ms / 1000) << "s\n";
            recent_pnls_.clear();
        }

        auto it = dir_positions_.begin();
        while (it != dir_positions_.end()) {
            if (now < it->entry_ms) { ++it; continue; }

            // FIX: пауза теперь проверяется ТОЛЬКО в блоке входа (ниже).
            // Открытые позиции продолжают управляться: exit, markout, запись в БД.
            // Раньше пауза «замораживала» позиции на 15 мин без exit-логики.

            auto [fb, fa] = sharded_engine_->get_venue_bbo(it->symbol, it->follower_venue.c_str());
            if (fb <= 0.0 || fa <= 0.0) { ++it; continue; }

            if (!it->entered) {

                if (now < strategy_pause_until_ms_.load(std::memory_order_relaxed)) {
                    ++it; continue;
                }

                auto fbbo = sharded_engine_->get_venue_bbo_full(
                        it->symbol, it->follower_venue.c_str());
                if (fbbo.bid <= 0.0 || fbbo.ask <= 0.0) {
                    it = dir_positions_.erase(it);
                    continue;
                }

                const double bid_liq_usd = fbbo.bid_size * fbbo.bid;
                const double ask_liq_usd = fbbo.ask_size * fbbo.ask;
                const double top_liq_usd = std::min(bid_liq_usd, ask_liq_usd);

                if (top_liq_usd < cfg_.dir_min_top_liq_usd) {
                    std::cerr << "[DIR-ENTRY-ABORT] " << it->symbol
                              << " top_liq=$" << top_liq_usd
                              << " < $" << cfg_.dir_min_top_liq_usd << "\n";
                    stats_.dir_aborted_thin++;
                    it = dir_positions_.erase(it);
                    continue;
                }

                const double computed_size = std::min(cfg_.dir_max_order_usd,
                                                      top_liq_usd * cfg_.dir_top_liq_safety);
                if (computed_size < cfg_.dir_min_order_usd) {
                    std::cerr << "[DIR-ENTRY-ABORT] " << it->symbol
                              << " size=$" << computed_size
                              << " < $" << cfg_.dir_min_order_usd
                              << " (top_liq=$" << top_liq_usd << ")\n";
                    stats_.dir_aborted_thin++;               // ← БЕЗ lock_guard
                    it = dir_positions_.erase(it);
                    continue;
                }

                // ═══ Store size — PnL bps will use it for $ conversion ═══
                it->order_size_usd = computed_size;
                // ═══ Check 1: leader hasn't reverted since signal ═══
                auto obbo = sharded_engine_->get_venue_bbo_full(
                        it->symbol, it->source_venue_name.c_str());
                if (obbo.bid <= 0.0 || obbo.ask <= 0.0) {
                    it = dir_positions_.erase(it);
                    continue;
                }
                const double om_now = (obbo.bid + obbo.ask) / 2.0;
                const double leader_move_since_signal = (it->direction > 0)
                                                        ? (om_now - it->oracle_mid_entry) / it->oracle_mid_entry * 10000.0
                                                        : (it->oracle_mid_entry - om_now) / it->oracle_mid_entry * 10000.0;

                if (leader_move_since_signal < -cfg_.dir_leader_revert_bps) {
                    std::cerr << "[DIR-ENTRY-ABORT] " << it->symbol
                              << " leader reverted " << leader_move_since_signal << "bps"
                              << " (thr=-" << cfg_.dir_leader_revert_bps << ")\n";
                    it = dir_positions_.erase(it);
                    continue;
                }

                const double current_lag_bps = (it->direction > 0)
                                               ? (om_now - fa) / fa * 10000.0
                                               : (fb - om_now) / om_now * 10000.0;

//  stricter lag thresholds for non-leader signals
                const double eff_min_lag_bps = cfg_.dir_min_lag_bps * it->strict_mult;
                const double eff_lag_ratio = std::min(1.0, cfg_.dir_min_lag_ratio * it->strict_mult);
                const double min_lag_bps = std::max(eff_min_lag_bps,
                                                    it->initial_lag_bps * eff_lag_ratio);
                if (current_lag_bps < min_lag_bps) {
                    std::cerr << "[DIR-ENTRY-ABORT] " << it->symbol
                              << " lag gone: " << it->initial_lag_bps
                              << " → " << current_lag_bps
                              << " (need " << min_lag_bps
                              << (it->strict_mult > 1.0 ? " [non-leader]" : "") << ")\n";
                    it = dir_positions_.erase(it);
                    continue;
                }

                // ═══ Check 3: expected profit at entry covers fee ═══
                const double entry_spread_bps = (fa - fb) / ((fb + fa) / 2.0) * 10000.0;
// Ожидаемый slippage на входе — та же sqrt-модель
                const double size_ratio_est    = computed_size / std::max(top_liq_usd, 1.0);
                const double expected_entry_slip =
                        cfg_.dir_entry_slippage_base_bps * std::sqrt(size_ratio_est);
                const double expected_net =
                        current_lag_bps - entry_spread_bps - cfg_.dir_fee_bps - expected_entry_slip;
                const double min_expected_net = (it->strict_mult > 1.0)
                                                ? cfg_.dir_non_leader_extra_ev_bps
                                                : 0.0;
                if (expected_net < min_expected_net) {
                    std::cerr << "[DIR-ENTRY-ABORT] " << it->symbol
                              << " exp_net=" << expected_net
                              << " (need " << min_expected_net
                              << (it->strict_mult > 1.0 ? " [non-leader]" : "") << ")\n";
                    it = dir_positions_.erase(it);
                    continue;
                }

                // ═══ NEW: Toxic filter v2 ═══
// Проверяем adverse-сигналы перед входом:
// - follower OFI против нас
// - follower depth decay на adverse стороне
// - leader multi-horizon OFI aligned против нас
// - spread expanded
// Если >= dir_toxic_skip_count — skip. Если 1 — stricter lag.
                {
                    auto tox = detect_toxicity(it->symbol, it->follower_venue,
                                               it->source_venue_name, it->direction,
                                               entry_spread_bps, it->spread_at_entry_bps,
                                               0.0, 0.0);
                    int tox_count = tox.count();

                    if (tox_count >= cfg_.dir_toxic_skip_count) {
                        std::cerr << "[DIR-ENTRY-ABORT] " << it->symbol
                                  << " TOXIC count=" << tox_count
                                  << " (" << tox.reason_string() << ")\n";
                        stats_.dir_skipped_toxic++;
                        it = dir_positions_.erase(it);
                        continue;
                    }
                    if (tox_count == 1) {
                        // Один adverse-сигнал — применяем stricter lag
                        // (аналогично variant C, но без strict_mult изменения — просто локально)
                        // Требуем больший expected_net
                        if (expected_net < cfg_.dir_non_leader_extra_ev_bps) {
                            std::cerr << "[DIR-ENTRY-ABORT] " << it->symbol
                                      << " TOXIC_1 expected_net=" << expected_net
                                      << " < " << cfg_.dir_non_leader_extra_ev_bps
                                      << " (" << tox.reason_string() << ")\n";
                            stats_.dir_skipped_toxic++;
                            it = dir_positions_.erase(it);
                            continue;
                        }
                    }
                }

                // ═══ All checks passed — enter ═══
// ═══ All checks passed — model realistic execution ═══
                thread_local std::mt19937 entry_rng{std::random_device{}()};
                const double bbo_hit_px = (it->direction > 0) ? fa : fb;

                auto entry_fill = model_taker_execution(
                        bbo_hit_px, top_liq_usd, computed_size,
                        it->direction,
                        cfg_.dir_entry_slippage_base_bps,
                        cfg_.dir_max_fill_multiplier,
                        cfg_.dir_reject_prob,
                        entry_rng);

                if (entry_fill.rejected) {
                    std::cerr << "[DIR-ENTRY-REJECT] " << it->symbol
                              << " reason=" << entry_fill.reject_reason << "\n";
                    stats_.dir_rejected++;
                    it = dir_positions_.erase(it);
                    continue;
                }

                if (entry_fill.fill_ratio < cfg_.dir_min_fill_ratio) {
                    std::cerr << "[DIR-ENTRY-ABORT] " << it->symbol
                              << " partial fill too low: " << entry_fill.fill_ratio
                              << " (order=$" << computed_size
                              << " top_liq=$" << top_liq_usd << ")\n";
                    stats_.dir_rejected++;
                    it = dir_positions_.erase(it);
                    continue;
                }

                it->follower_bid_entry    = fb;
                it->follower_ask_entry    = fa;
                it->entry_px              = entry_fill.fill_px;
                it->entry_slippage_bps    = entry_fill.slippage_bps;
                it->fill_ratio            = entry_fill.fill_ratio;
                it->filled_usd            = computed_size * entry_fill.fill_ratio;
                const double m            = (fb + fa) / 2.0;
                it->entry_follower_spread_bps = m > 0 ? (fa - fb) / m * 10000.0 : 0.0;
                it->entered = true;

                std::cout << "[DIR-ENTRY] " << it->symbol
                          << " dir=" << it->direction
                          << " fill_px=" << it->entry_px
                          << " slip=" << it->entry_slippage_bps << "bps"
                          << " fill_ratio=" << it->fill_ratio << "\n";
            }

            const double actual_entry_px = it->entry_px;
            const double exit_px = (it->direction > 0) ? fb : fa;
            const double current_follower_mid = (fb + fa) / 2.0;

            auto [oracle_bid_now, oracle_ask_now] = sharded_engine_->get_venue_bbo(
                    it->symbol, it->source_venue_name.c_str());
            const double oracle_mid_now = (oracle_bid_now + oracle_ask_now) / 2.0;

            // Защита от деления на ноль
            const double safe_exit_px = (exit_px > 0.0) ? exit_px : 1.0;
            const double safe_binance_mid = (oracle_mid_now > 0.0) ? oracle_mid_now : 1.0;
            const double safe_entry_px = (actual_entry_px > 0.0) ? actual_entry_px : 1.0;
            const double safe_entry_mid = (it->oracle_mid_entry > 0.0) ? it->oracle_mid_entry : 1.0;

            const double current_lag_bps = (it->direction > 0)
                                           ? (safe_binance_mid - safe_exit_px) / safe_exit_px * 10000.0
                                           : (safe_exit_px - safe_binance_mid) / safe_binance_mid * 10000.0;

            const double raw_pnl_bps = (it->direction > 0)
                                       ? (exit_px - actual_entry_px) / safe_entry_px * 10000.0
                                       : (actual_entry_px - exit_px) / safe_entry_px * 10000.0;

            const double dynamic_stop_bps = std::max(it->entry_follower_spread_bps + cfg_.dir_fee_bps + 7.0, 15.0);
            const uint64_t time_in_trade_ms = now - it->entry_ms;
            const double current_exec_bps = raw_pnl_bps;
            if (current_exec_bps > it->max_exec_bps) {
                it->max_exec_bps = current_exec_bps;
            }

            // ═══ MULTI-HORIZON MARKOUT TRACKING ═══
            if (it->markouts.t_100ms == 0 && time_in_trade_ms >= 100) {
                it->markouts.mid_100ms = current_follower_mid;
                it->markouts.t_100ms = now;
            }
            if (it->markouts.t_500ms == 0 && time_in_trade_ms >= 500) {
                it->markouts.mid_500ms = current_follower_mid;
                it->markouts.t_500ms = now;
            }
            if (it->markouts.t_1000ms == 0 && time_in_trade_ms >= 1000) {
                it->markouts.mid_1000ms = current_follower_mid;
                it->markouts.t_1000ms = now;
            }
            // ═══════════════════════════════════════

            bool do_exit = false;
            std::string reason;
            auto exit_bbo_ref = sharded_engine_->get_venue_bbo_full(
                    it->symbol, it->follower_venue.c_str());
// FIX: TP триггерился по current_exec_bps (BBO без slippage), а выход
// потом моделировался с model_taker_execution (slippage 2-5 bps).
// TP мог закрыться в убыток (raw 11 - slippage 4 - fee 12 = -5).
// Теперь требуем, чтобы current_exec_bps покрывал fee + ожидаемый exit slip.

// Грубая оценка slippage на выходе (та же sqrt-модель, что в model_taker_execution)
            const double exit_bbo_sz_bid = exit_bbo_ref.bid_size * exit_bbo_ref.bid;
            const double exit_bbo_sz_ask = exit_bbo_ref.ask_size * exit_bbo_ref.ask;
            const double exit_top_liq_est = std::min(exit_bbo_sz_bid, exit_bbo_sz_ask);
            const double exit_size_est = it->order_size_usd * it->fill_ratio;
            const double size_ratio_exit = exit_size_est / std::max(exit_top_liq_est, 1.0);
            const double expected_exit_slip_bps =
                    std::min(15.0, cfg_.dir_exit_slippage_base_bps * std::sqrt(std::max(size_ratio_exit, 0.01)));

            const double tp_min_exec_bps =
                    cfg_.dir_fee_bps + expected_exit_slip_bps + 2.0;   // +2 bps buffer

            if (cfg_.dir_tp_enabled &&
                it->max_exec_bps >= cfg_.dir_tp_markout_bps &&
                (it->max_exec_bps - current_exec_bps) >= cfg_.dir_trail_gap_bps &&
                current_exec_bps > tp_min_exec_bps) {     // ← было > dir_fee_bps
                do_exit = true;
                reason = "TRAIL_TP";
            }
            // ═══ существующие условия (используем else if) ═══
            else if (!do_exit) {
                const double current_leader_move_bps = (it->direction > 0)
                                                       ? (safe_binance_mid - safe_entry_mid) / safe_entry_mid * 10000.0
                                                       : (safe_entry_mid - safe_binance_mid) / safe_entry_mid * 10000.0;

//                if (current_leader_move_bps < -25.0) {
//                    do_exit = true;
//                    reason = "TOXIC_REVERT";
//                }
//                else if (std::abs(current_leader_move_bps) < std::abs(it->move_bps) * 0.5) {
//                    do_exit = true;
//                    reason = "LEADER_REVERTED";
//                }

                const double follower_mid_entry = (it->follower_bid_entry + it->follower_ask_entry) / 2.0;
                const double follower_mid_now = (fb + fa) / 2.0;
                const double entry_spread_bps_now = (fa - fb) / ((fb + fa) / 2.0) * 10000.0;
                auto tox = detect_toxicity(
                        it->symbol, it->follower_venue, it->source_venue_name,
                        it->direction,
                        entry_spread_bps_now,                 // current spread (follower)
                        it->entry_follower_spread_bps,    // spread at entry
                        follower_mid_now,
                        follower_mid_entry);

                const int tox_count = tox.count();

                // Агрессивный выход: 3+ adverse → выходим даже в плюсе (momentum развернулся)
                if (tox_count >= cfg_.dir_toxic_exit_aggressive) {
                    do_exit = true;
                    reason = "TOXIC_EXIT_AGGR";
                }
                    // Обычный выход: 2+ adverse + мы в минусе → выходим (защита от SL)
                else if (tox_count >= cfg_.dir_toxic_exit_count &&
                         raw_pnl_bps <= cfg_.dir_toxic_exit_max_pnl_bps) {
                    do_exit = true;
                    reason = "TOXIC_EXIT";
                }

                if (!do_exit && raw_pnl_bps <= -dynamic_stop_bps) {
                    do_exit = true;
                    reason = "STOP_LOSS";
                }
                else if (current_lag_bps <= cfg_.dir_convergence_threshold_bps && time_in_trade_ms >= 200) {
                    const double leader_still_moved_bps = (it->direction > 0)
                                                          ? (safe_binance_mid - safe_entry_mid) / safe_entry_mid * 10000.0
                                                          : (safe_entry_mid - safe_binance_mid) / safe_entry_mid * 10000.0;
                    if (leader_still_moved_bps > 0) {
                        do_exit = true;
                        reason = "CONVERGENCE";
                    }
                }
//                else if (time_in_trade_ms >= cfg_.dir_exit_timeout_ms) {
//                    do_exit = true;
//                    reason = "TIMEOUT";
//                }
            }

            if (do_exit) {
                // Моделируем реальный taker-выход (свежий BBO, с slippage)
                thread_local std::mt19937 exit_rng{std::random_device{}()};

                const double exit_bbo_px  = (it->direction > 0) ? exit_bbo_ref.bid : exit_bbo_ref.ask;
                const double exit_top_liq = std::min(exit_bbo_ref.bid * exit_bbo_ref.bid_size,
                                                     exit_bbo_ref.ask * exit_bbo_ref.ask_size);
                const double exit_size_usd = it->order_size_usd * it->fill_ratio;

                // Выход противоположен входу: long → бьём bid, short → бьём ask
                auto exit_fill = model_taker_execution(
                        exit_bbo_px, exit_top_liq, exit_size_usd,
                        -it->direction,
                        cfg_.dir_exit_slippage_base_bps,
                        cfg_.dir_max_fill_multiplier,
                        cfg_.dir_reject_prob,
                        exit_rng);

                const double exit_latency_penalty_bps =
                        static_cast<double>(cfg_.dir_exit_latency_ms) / 1000.0 * 2.5;  // ~0.45 bps за 180ms

                if (!exit_fill.rejected) {
                    if (it->direction > 0) {
                        // long exit → продаём → бьём bid → цена хуже
                        exit_fill.fill_px *= (1.0 - exit_latency_penalty_bps / 10000.0);
                    } else {
                        // short exit → покупаем → бьём ask → цена хуже
                        exit_fill.fill_px *= (1.0 + exit_latency_penalty_bps / 10000.0);
                    }
                    exit_fill.slippage_bps += exit_latency_penalty_bps;
                }

                // Reject на выходе = forced fill с worst-case slippage
                // (сидеть в позиции из-за реджекта биржи нельзя — это ещё хуже)
                if (exit_fill.rejected) {
                    exit_fill.slippage_bps = 20.0;
                    exit_fill.fill_ratio   = 1.0;
                    exit_fill.fill_px = (it->direction > 0)
                                        ? exit_bbo_px * (1.0 - 20.0 / 10000.0)
                                        : exit_bbo_px * (1.0 + 20.0 / 10000.0);
                }

                it->exit_slippage_bps = exit_fill.slippage_bps;
                exit_info.push_back({*it, {exit_fill.fill_px, reason}});
                it = dir_positions_.erase(it);
            } else {
                ++it;
            }
        }
    }

    // Обработка выходов (вне лока)
    for (const auto& [pos, p] : exit_info) {
        const double exit_px = p.first;
        const std::string& reason = p.second;

        // ИСПРАВЛЕНИЕ: time_in_trade_ms теперь вычисляется здесь, в правильной области видимости
        const uint64_t time_in_trade_ms = now - pos.entry_ms;

        const double safe_pos_entry = (pos.entry_px > 0.0) ? pos.entry_px : 1.0;
        const double raw_pnl_bps = (pos.direction > 0)
                                   ? (exit_px - safe_pos_entry) / safe_pos_entry * 10000.0
                                   : (safe_pos_entry - exit_px) / safe_pos_entry * 10000.0;
        const double realized_pnl = raw_pnl_bps - cfg_.dir_fee_bps;
        const double realized_pnl_usd = realized_pnl / 10000.0 * pos.filled_usd;
        double mk_1000_bps = 0.0;
        if (pos.markouts.t_1000ms > 0 && pos.markouts.mid_1000ms > 0) {
            mk_1000_bps = (pos.direction > 0)
                          ? (pos.markouts.mid_1000ms - safe_pos_entry) / safe_pos_entry * 10000.0
                          : (safe_pos_entry - pos.markouts.mid_1000ms) / safe_pos_entry * 10000.0;
        }

        // ═══ UPDATE TOXIC TRACKER & BLACKLIST ═══
// ═══ UPDATE TOXIC TRACKER & BLACKLIST ═══
        if (time_in_trade_ms <= 500) {
            toxic_tracker_.add_markout(realized_pnl);
        }

// Per-symbol stats + auto-blacklist
        {
            std::lock_guard lk(mtx_);
            auto& st = symbol_stats_[pos.symbol];
            if (now - st.last_reset_ms > 24 * 3600 * 1000) {
                st = SymbolStats{};  // reset
                st.last_reset_ms = now;
            }
            st.n_trades++;
            st.net_pnl += realized_pnl;
            if (realized_pnl > 0) st.n_wins++;

            if (st.n_trades >= (int)cfg_.dir_auto_blacklist_n &&
                st.net_pnl < cfg_.dir_auto_blacklist_net_bps) {
                symbol_blacklist_until_[pos.symbol] = now + 3600000;
                std::cerr << "[DIR-AUTO-BLACKLIST] " << pos.symbol
                          << " n=" << st.n_trades
                          << " net=" << st.net_pnl << "bps → 1h\n";
                st.n_trades = 0; st.net_pnl = 0.0; st.n_wins = 0;
            }
            recent_pnls_.emplace_back(now, realized_pnl);
        }

        // ═══ NEW: short cooldown after ANY meaningful loss ═══
        if (realized_pnl < -8.0) {
            const uint64_t cooldown_ms = 300'000;  // 5 минут
            auto it_bl = symbol_blacklist_until_.find(pos.symbol);
            uint64_t existing_until = (it_bl != symbol_blacklist_until_.end()) ? it_bl->second : 0;
            symbol_blacklist_until_[pos.symbol] = std::max(existing_until, now + cooldown_ms);
            std::cerr << "[DIR-SYMBOL-COOLDOWN] " << pos.symbol
                      << " blocked 5min (pnl=" << realized_pnl << ")\n";
        }
        // ═══════════════════════════════════════

        double mk_100_bps = 0.0;
        if (pos.markouts.t_100ms > 0 && pos.markouts.mid_100ms > 0) {
            mk_100_bps = (pos.direction > 0)
                         ? (pos.markouts.mid_100ms - safe_pos_entry) / safe_pos_entry * 10000.0
                         : (safe_pos_entry - pos.markouts.mid_100ms) / safe_pos_entry * 10000.0;
        }

        double mk_500_bps = 0.0;
        if (pos.markouts.t_500ms > 0 && pos.markouts.mid_500ms > 0) {
            mk_500_bps = (pos.direction > 0)
                         ? (pos.markouts.mid_500ms - safe_pos_entry) / safe_pos_entry * 10000.0
                         : (safe_pos_entry - pos.markouts.mid_500ms) / safe_pos_entry * 10000.0;
        }

        {
            DirectionalRecord record;
            record.pos = pos;
            record.exit_px = exit_px;
            record.reason = reason;
            record.follower_bid_entry = pos.follower_bid_entry;
            record.follower_ask_entry = pos.follower_ask_entry;
            record.exit_ms = now;
            record.realized_pnl = realized_pnl;
            record.fee_bps = cfg_.dir_fee_bps;
            record.markout_100ms_mid = mk_100_bps;
            record.markout_500ms_mid = mk_500_bps;
            record.order_size_usd = pos.order_size_usd;
            async_persist_directional(std::move(record));
        }

        {
            std::lock_guard lk(mtx_);
            stats_.dir_closed++;
            stats_.dir_sum_pnl_bps += realized_pnl;
            stats_.dir_sum_pnl_usd += realized_pnl_usd;
            if (realized_pnl > 0) stats_.dir_profitable++;

            if (reason == "CONVERGENCE") stats_.dir_conv_exits++;
            else if (reason == "STOP_LOSS" || reason == "TOXIC_REVERT" || reason == "LEADER_REVERTED") stats_.dir_sl_exits++;
            else stats_.dir_timeout_exits++;
        }

        std::cout << "[DIR-CLOSE] " << pos.symbol << " dir=" << pos.direction
                  << " reason=" << reason << " pnl=" << std::setprecision(2) << realized_pnl << "bps"
                  << " entry_slip=" << pos.entry_slippage_bps << "bps"
                  << " exit_slip=" << pos.exit_slippage_bps << "bps"
                  << " fill_ratio=" << pos.fill_ratio
                  << " dur=" << time_in_trade_ms << "ms\n";
    }
}

void ArbPaperExecutor::persist_directional(
        const DirectionalPosition& pos, double exit_px, const char* reason,
        double follower_bid_entry, double follower_ask_entry, uint64_t exit_ms,
        double realized_pnl, double fee_bps,
        double markout_100ms_mid, double markout_500ms_mid,
        double order_size_usd, double filled_usd, double fill_ratio) {

    std::lock_guard<std::mutex> lk(db_conn_mtx_);
    ensure_connection_locked();
    if (!conn_ || !conn_->is_open()) return;

    try {
        pqxx::work txn(*conn_);
        txn.exec(
                "INSERT INTO mm_arb_directional_paper "
                "(symbol, direction, follower_venue, oracle_venue, oracle_mid_entry, "
                " follower_bid_entry, follower_ask_entry, entry_px, move_bps, "
                " spread_at_entry, detected_ms, entry_ms, exit_px, exit_reason, "
                " exit_ms, duration_ms, realized_pnl_bps, fee_bps, "
                " markout_100ms_bps, markout_500ms_bps, order_size_usd, filled_usd, fill_ratio) "
                "VALUES ($1,$2,$3,$4,$5, $6,$7,$8,$9, $10,$11,$12,$13,$14, $15,$16,$17,$18, $19,$20,$21, $22,$23)",
                pqxx::params{
                        pos.symbol, pos.direction, pos.follower_venue, pos.source_venue_name,
                        pos.oracle_mid_entry,
                        follower_bid_entry, follower_ask_entry, pos.entry_px, pos.move_bps,
                        pos.spread_at_entry_bps, pos.detected_ms, pos.entry_ms, exit_px, reason,
                        exit_ms, (exit_ms - pos.entry_ms), realized_pnl, fee_bps,
                        markout_100ms_mid, markout_500ms_mid, order_size_usd, filled_usd, fill_ratio
                });
        txn.commit();
    } catch (const pqxx::broken_connection& e) {
        std::cerr << "[PaperExec] persist_dir broken conn: " << e.what() << "\n";
        try { if (conn_) conn_->close(); } catch (...) {}
    } catch (const std::exception& e) {
        std::cerr << "[PaperExec] persist_directional error: " << e.what() << "\n";
    }
}

void ArbPaperExecutor::do_autoblock_directional() {
    std::lock_guard<std::mutex> lk(db_conn_mtx_);
    ensure_connection_locked();
    if (!conn_ || !conn_->is_open()) {
        std::cerr << "[PaperExec] autoblock_dir: PG unavailable\n";
        return;
    }
    const uint64_t now = std::chrono::duration_cast<std::chrono::milliseconds>(
            std::chrono::system_clock::now().time_since_epoch()).count();

    try {
        pqxx::work txn(*conn_);
        auto r = txn.exec(
                "INSERT INTO mm_arb_symbol_blacklist (symbol, reason) "
                "SELECT symbol, 'dir_auto: n=' || COUNT(*) || ' avg=' || ROUND(AVG(realized_pnl_bps)::numeric, 2) "
                "FROM mm_arb_directional_paper "
                "WHERE created_at > NOW() - INTERVAL '24 hours' "
                "GROUP BY symbol "
                "HAVING COUNT(*) >= 5 AND AVG(realized_pnl_bps) < -15.0 "
                "ON CONFLICT (symbol) DO NOTHING "
                "RETURNING symbol");
        txn.commit();

        // FIX: раньше DB-level auto-block писал только в mm_arb_symbol_blacklist,
        // но directional-стратегия читает symbol_blacklist_until_ (in-memory).
        // Теперь синхронизируем: добавляем в память с TTL 24h (как окно запроса).
        int added = 0;
        for (auto row : r) {
            std::string sym = row["symbol"].as<std::string>();
            {
                std::lock_guard lk2(mtx_);
                uint64_t existing = 0;
                auto it = symbol_blacklist_until_.find(sym);
                if (it != symbol_blacklist_until_.end()) existing = it->second;
                symbol_blacklist_until_[sym] = std::max(existing, now + 24ULL * 3600 * 1000);
            }
            added++;
            std::cerr << "[DIR-AUTO-BLACKLIST-DB] " << sym << "\n";
        }
        if (added > 0) {
            std::cerr << "[PaperExec] directional auto-blocked " << added << " symbols\n";
        }
    } catch (const pqxx::broken_connection& e) {
        std::cerr << "[PaperExec] autoblock_dir broken conn: " << e.what() << "\n";
        try { if (conn_) conn_->close(); } catch (...) {}
    } catch (const std::exception& e) {
        std::cerr << "[PaperExec] autoblock_dir failed: " << e.what() << "\n";
    }
}

// ═══ АСИНХРОННАЯ ЗАПИСЬ В БД ═══

void ArbPaperExecutor::async_persist(PaperRecord&& record) {
    {
        std::lock_guard<std::mutex> lock(db_mtx_);
        paper_queue_.push(std::move(record));
    }
    db_cv_.notify_one();
}

void ArbPaperExecutor::async_persist_directional(DirectionalRecord&& record) {
    {
        std::lock_guard<std::mutex> lock(db_mtx_);
        dir_queue_.push(std::move(record));
    }
    db_cv_.notify_one();
}

void ArbPaperExecutor::db_writer_loop() {
    std::cout << "[DB-Writer] Thread started\n";

    while (running_db_) {
        PaperRecord paper_rec;
        DirectionalRecord dir_rec;
        bool has_paper = false;
        bool has_dir = false;

        {
            std::unique_lock<std::mutex> lock(db_mtx_);
            // Ждем, пока появится запись или мы остановимся
            db_cv_.wait_for(lock, std::chrono::milliseconds(100), [this] {
                return !paper_queue_.empty() || !dir_queue_.empty() || !running_db_;
            });

            if (!paper_queue_.empty()) {
                paper_rec = std::move(paper_queue_.front());
                paper_queue_.pop();
                has_paper = true;
            }
            if (!dir_queue_.empty()) {
                dir_rec = std::move(dir_queue_.front());
                dir_queue_.pop();
                has_dir = true;
            }
        }

        // Пишем в БД (это может занять 10-100 мс, но не блокирует основной поток!)
        if (has_paper) {
            persist(paper_rec.symbol, paper_rec.direction, paper_rec.detected_ms, paper_rec.exec_at_ms,
                    cfg_.execution_latency_ms,
                    paper_rec.spread_at_detect, paper_rec.spread_at_exec,
                    paper_rec.realized_pnl, paper_rec.filled,
                    paper_rec.available_liquidity_usd,
                    paper_rec.spread_expansion_bps,
                    paper_rec.hedge_failed,
                    paper_rec.reject_reason,
                    paper_rec.leader_venue, paper_rec.follower_venue,
                    paper_rec.order_size_usd,
                    paper_rec.filled_usd,
                    paper_rec.fill_ratio);   // ← NEW три аргумента);
        }

        if (has_dir) {
            persist_directional(dir_rec.pos, dir_rec.exit_px, dir_rec.reason.c_str(),
                                dir_rec.follower_bid_entry, dir_rec.follower_ask_entry,
                                dir_rec.exit_ms, dir_rec.realized_pnl, dir_rec.fee_bps,
                                dir_rec.markout_100ms_mid, dir_rec.markout_500ms_mid, dir_rec.order_size_usd,  dir_rec.pos.filled_usd, dir_rec.pos.fill_ratio);
        }
    }

    // Дренаж очереди перед завершением
    std::cout << "[DB-Writer] Draining remaining records...\n";
    while (true) {
        PaperRecord paper_rec;
        DirectionalRecord dir_rec;
        bool has_paper = false;
        bool has_dir = false;

        {
            std::lock_guard<std::mutex> lock(db_mtx_);
            if (!paper_queue_.empty()) {
                paper_rec = std::move(paper_queue_.front());
                paper_queue_.pop();
                has_paper = true;
            }
            if (!dir_queue_.empty()) {
                dir_rec = std::move(dir_queue_.front());
                dir_queue_.pop();
                has_dir = true;
            }
        }

        if (!has_paper && !has_dir) break;

        if (has_paper) {
            persist(paper_rec.symbol, paper_rec.direction, paper_rec.detected_ms, paper_rec.exec_at_ms,
                    cfg_.execution_latency_ms,
                    paper_rec.spread_at_detect, paper_rec.spread_at_exec,
                    paper_rec.realized_pnl, paper_rec.filled,
                    paper_rec.available_liquidity_usd,
                    paper_rec.spread_expansion_bps,
                    paper_rec.hedge_failed,
                    paper_rec.reject_reason,
                    paper_rec.leader_venue, paper_rec.follower_venue,
                    paper_rec.order_size_usd,
                    paper_rec.filled_usd,
                    paper_rec.fill_ratio);   // ← NEW три аргумента);
        }
        if (has_dir) {
            persist_directional(dir_rec.pos, dir_rec.exit_px, dir_rec.reason.c_str(),
                                dir_rec.follower_bid_entry, dir_rec.follower_ask_entry,
                                dir_rec.exit_ms, dir_rec.realized_pnl, dir_rec.fee_bps,
                                dir_rec.markout_100ms_mid, dir_rec.markout_500ms_mid, dir_rec.order_size_usd,  dir_rec.pos.filled_usd, dir_rec.pos.fill_ratio);
        }
    }

    std::cout << "[DB-Writer] Thread finished\n";
}

void ArbPaperExecutor::set_sharded_engine(std::shared_ptr<ShardedSignalEngine> engine) {
    sharded_engine_ = engine;
}

void ArbPaperExecutor::schedule_autoblock() {
    autoblock_timer_.expires_after(std::chrono::minutes(5));
    autoblock_timer_.async_wait([this](boost::system::error_code ec) {
        if (ec || !running_) {
            return;
        }

        try {
            do_autoblock();
        } catch (const std::exception& e) {
            std::cerr << "[AUTOBLOCK-EXC] " << e.what() << "\n";
        } catch (...) {
            std::cerr << "[AUTOBLOCK-EXC] unknown\n";
        }
        if (running_) {
            schedule_autoblock();   // всегда перевзводим — иначе цепочка умрёт
        }
    });
}

void ArbPaperExecutor::ensure_connection_locked() {
    if (conn_ && conn_->is_open()) return;
    try {
        conn_ = std::make_shared<pqxx::connection>(pg_conn_str_);
        std::cerr << "[PaperExec] PG connected/reconnected\n";
    } catch (const std::exception& e) {
        std::cerr << "[PaperExec] PG reconnect failed: " << e.what() << "\n";
        conn_.reset();
    }
}

auto ArbPaperExecutor::detect_toxicity(
        const std::string& symbol,
        const std::string& follower,
        const std::string& leader,
        int direction,
        double current_spread,
        double initial_spread,
        double follower_mid_now,
        double follower_mid_entry) const -> ArbPaperExecutor::ToxicSignals {
    ToxicSignals toxic_signals;
    if (!sharded_engine_) {
        return toxic_signals;
    }

    // 1. Follower book OFI (existing)
    {
        double ofi = sharded_engine_->get_follower_ofi(symbol, follower.c_str());
        if (direction > 0 && ofi < -cfg_.dir_toxic_ofi_threshold) {
            toxic_signals.follower_ofi_adverse = true;
        }

        if (direction < 0 && ofi >  cfg_.dir_toxic_ofi_threshold) {
            toxic_signals.follower_ofi_adverse = true;
        }
    }

    // 2. Follower depth decay (existing)
    {
        auto fof = sharded_engine_->get_toxic_features(symbol, follower.c_str());
        if (direction > 0 && fof.bid_depth_decay_per_sec > cfg_.dir_toxic_depth_decay_usd) {
            toxic_signals.follower_depth_adverse = true;
        }

        if (direction < 0 && fof.ask_depth_decay_per_sec > cfg_.dir_toxic_depth_decay_usd) {
            toxic_signals.follower_depth_adverse = true;
        }
    }

    // 3. Leader multi-horizon OFI (existing)
    {
        auto lof = sharded_engine_->get_toxic_features(symbol, leader.c_str());
        int align = lof.mh_ofi.alignment();
        double mag = lof.mh_ofi.magnitude();
        if (mag >= cfg_.dir_toxic_leader_ofi_mag) {
            if (direction > 0 && align == -1) {
                toxic_signals.leader_ofi_adverse = true;
            }

            if (direction < 0 && align == +1) {
                toxic_signals.leader_ofi_adverse = true;
            }
        }
    }

    // 4. Spread expanded (existing)
    if (current_spread > initial_spread * 1.5) {
        toxic_signals.spread_expanded = true;
    }

    // 5. NEW: Follower trade flow imbalance (volume-based)
    {
        double flow_imbalance = sharded_engine_->get_trade_flow_imbalance(symbol, follower.c_str());
        if (direction > 0 && flow_imbalance < -cfg_.dir_toxic_flow_imbalance) {
            toxic_signals.follower_flow_adverse = true;
        }

        if (direction < 0 && flow_imbalance >  cfg_.dir_toxic_flow_imbalance) {
            toxic_signals.follower_flow_adverse = true;
        }
    }

    // 6. NEW: Cross-venue divergence
    // follower mid движется против нас относительно entry.
    // Для LONG: follower_mid должен расти. Если падает → adverse.
    // Для SHORT: follower_mid должен падать. Если растёт → adverse.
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

// ═══════════════════════════════════════════════════════════════
// Maker-first MM
// ═══════════════════════════════════════════════════════════════

void ArbPaperExecutor::mm_start() {
    static std::atomic<bool> mm_started{false};
    if (mm_started.exchange(true)) {
        std::cerr << "[MM] mm_start() already called — skipping\n";
        return;
    }

    if (!cfg_.mm_enabled) return;
    if (!sharded_engine_) {
        std::cerr << "[MM] no sharded_engine — skipping MM start\n";
        return;
    }
    if (cfg_.mm_symbols.empty()) {
        std::cerr << "[MM] no symbols configured — skipping MM start\n";
        return;
    }
    std::cout << "[MM] started | follower=" << cfg_.mm_follower_venue
              << " edge=" << cfg_.mm_edge_bps << "bps"
              << " lag=" << cfg_.mm_oracle_lag_bps << "bps"
              << " fill_prob_base=" << cfg_.mm_fill_prob_base
              << " adverse_prob=" << cfg_.mm_adverse_prob
              << " symbols=" << cfg_.mm_symbols.size() << std::endl;
    mm_schedule_tick();
}

void ArbPaperExecutor::mm_stop() {
    mm_timer_.cancel();
}

void ArbPaperExecutor::mm_schedule_tick() {
    mm_timer_.expires_after(std::chrono::milliseconds(5));
    mm_timer_.async_wait([this](boost::system::error_code ec) {
        if (ec || !running_ || !cfg_.mm_enabled) return;
        try { mm_tick(); }
        catch (const std::exception& e) { std::cerr << "[MM-EXC] " << e.what() << "\n"; }
        mm_schedule_tick();
    });
}

void ArbPaperExecutor::mm_tick() {
    const uint64_t now = std::chrono::duration_cast<std::chrono::milliseconds>(
            std::chrono::system_clock::now().time_since_epoch()).count();

    for (const auto& sym : cfg_.mm_symbols) {
        mm_process_symbol(sym);
    }
    mm_execute_hedges();

    // Periodic diagnostic (60s)
    if (now - mm_last_diag_ms_ >= 60'000) {
        mm_last_diag_ms_ = now;
        std::lock_guard lk(mtx_);
        std::cerr << "[MM-DIAG-60s] fills=" << mm_stats_.fills
                  << " hedged=" << mm_stats_.hedged
                  << " hedge_failed=" << mm_stats_.hedge_failed
                  << " profitable=" << mm_stats_.profitable
                  << " pnl_bps_sum=" << std::setprecision(2) << mm_stats_.pnl_bps_sum
                  << " pnl_usd_sum=" << mm_stats_.pnl_usd_sum
                  << " open=" << mm_positions_.size() << "\n";
    }
}

void ArbPaperExecutor::mm_process_symbol(const std::string& symbol) {
    if (!sharded_engine_) return;

    const uint64_t now = std::chrono::duration_cast<std::chrono::milliseconds>(
            std::chrono::system_clock::now().time_since_epoch()).count();

    // ═══ Oracle BBO ═══
    auto [ob, oa] = sharded_engine_->get_venue_bbo(symbol, "binance");
    if (ob <= 0 || oa <= 0) return;
    const double oracle_mid = (ob + oa) / 2.0;

    // ═══ Follower BBO ═══
    const std::string& follower = cfg_.mm_follower_venue;
    auto fbbo = sharded_engine_->get_venue_bbo_full(symbol, follower.c_str());
    if (fbbo.bid <= 0 || fbbo.ask <= 0) return;
    const double fb = fbbo.bid, fa = fbbo.ask;
    const double fmid = (fb + fa) / 2.0;
    const double fspread_bps = (fa - fb) / fmid * 10000.0;

    // ═══ SAFETY 1: freshness (главный фикс против flood) ═══
    if (fbbo.ts_ms > 0 && now - fbbo.ts_ms > cfg_.mm_max_bbo_age_ms) {
        return;
    }
    if (fspread_bps > cfg_.mm_max_spread_bps) return;

    const double top_liq = std::min(fb * fbbo.bid_size, fa * fbbo.ask_size);
    if (top_liq < cfg_.mm_min_top_liq_usd) return;

    // ═══ SAFETY 2: no pending hedge for this symbol ═══
    {
        std::lock_guard lk(mtx_);
        for (const auto& p : mm_positions_) {
            if (p.symbol == symbol) return;
        }
    }

    // ═══ SAFETY 3: per-symbol cooldown ═══
    {
        std::lock_guard lk(mtx_);
        auto it = mm_last_fill_ms_.find(symbol);
        if (it != mm_last_fill_ms_.end() && now - it->second < cfg_.mm_cooldown_ms) {
            return;
        }
    }

    // ═══ SAFETY 4: rate limit per minute ═══
    if (now - mm_minute_window_start_ms_ >= 60'000) {
        mm_minute_window_start_ms_ = now;
        mm_fills_this_minute_ = 0;
    }
    if (mm_fills_this_minute_ >= cfg_.mm_max_fills_per_minute) {
        return;
    }

    // ═══ SAFETY 5: circuit breaker (глобальный, 60s окно) ═══
    if (now - mm_cb_window_start_ms_ >= 60'000) {
        mm_cb_window_start_ms_ = now;
        mm_cb_fills_ = 0;
    }
    if (mm_cb_fills_ >= cfg_.mm_circuit_breaker_fills) {
        return;   // молча пропускаем остаток минуты
    }

    // ═══ REALISM 1: oracle lag offset ═══
    // Наша котировка основана на устаревшем oracle (пока сигнал шёл до нас).
    // Сдвигаем котировку ПРОТИВ нас на mm_oracle_lag_bps — имитация latency.
    const double lag_frac = cfg_.mm_oracle_lag_bps / 10000.0;
    const double edge = cfg_.mm_edge_bps / 10000.0;
    const double our_bid = ob * (1.0 - edge - lag_frac);
    const double our_ask = oa * (1.0 + edge + lag_frac);

    // ═══ Fill detection ═══
    const bool bid_fill = (fa <= our_bid);
    const bool ask_fill = (fb >= our_ask);
    if (!bid_fill && !ask_fill) return;

    // ═══ SAFETY 6: reject probability (exchange rejects taker side) ═══
    thread_local std::mt19937 rng{std::random_device{}()};
    std::uniform_real_distribution<double> coin(0.0, 1.0);
    if (coin(rng) < cfg_.mm_reject_prob) return;

    // ═══ SAFETY 7: sanity check vs oracle ═══
    // Fill на 150+ bps от oracle — подозрительно (stale, decimal error).
    const double fill_px = bid_fill ? our_bid : our_ask;
    const double diff_vs_oracle_bps =
            std::abs(fill_px - oracle_mid) / oracle_mid * 10000.0;
    if (diff_vs_oracle_bps > cfg_.mm_max_fill_vs_oracle_bps) {
        std::cerr << "[MM-SKIP-SUSPICIOUS] " << symbol
                  << " fill_px=" << fill_px
                  << " oracle=" << oracle_mid
                  << " diff=" << diff_vs_oracle_bps << "bps\n";
        return;
    }

    // ═══ REALISM 2: fill_prob ═══
    // Другие MM котируют ближе к oracle → мы в хвосте очереди.
    // При 20 bps дислокации — 20% fill. При 100 bps — 60%.
    const double fill_prob = std::min(1.0,
                                      cfg_.mm_fill_prob_base + (diff_vs_oracle_bps - cfg_.mm_edge_bps) / cfg_.mm_fill_prob_div);
    if (coin(rng) > fill_prob) return;

    // ═══ Fill! ═══
    MMPosition pos;
    pos.id = next_mm_id_++;
    pos.symbol = symbol;
    pos.maker_venue = follower;
    pos.oracle_venue = "binance";
    pos.direction = bid_fill ? +1 : -1;
    pos.entry_px = fill_px;
    pos.entry_size_usd = cfg_.mm_quote_size_usd;
    pos.entry_filled_usd = cfg_.mm_quote_size_usd;
    pos.entry_fill_ratio = 1.0;
    pos.entry_ms = now;
    pos.hedge_due_ms = now + cfg_.mm_hedge_delay_ms;
    pos.oracle_mid_at_entry = oracle_mid;

    // ═══ REALISM 3: adverse_selection ═══
    // Агрессор на bybit не всегда хеджируется на binance (может на okx/другом).
    // 30% fills будут adverse — binance движется против нас.
    if (coin(rng) < cfg_.mm_adverse_prob) {
        pos.hedge_px_override = true;
        pos.adverse_shift_bps = cfg_.mm_adverse_move_bps;
    }

    pos.hedger_venue = mm_select_hedger(symbol, follower, pos.direction);
    if (pos.hedger_venue.empty()) return;

    // ═══ Register fill ═══
    {
        std::lock_guard lk(mtx_);
        mm_positions_.push_back(pos);
        mm_stats_.fills++;
        mm_last_fill_ms_[symbol] = now;
        mm_fills_this_minute_++;
        mm_cb_fills_++;
    }

    std::cout << "[MM-FILL] " << symbol
              << " dir=" << pos.direction
              << " entry=" << pos.entry_px
              << " hedger=" << pos.hedger_venue
              << " oracle=" << oracle_mid
              << " fill_prob=" << std::setprecision(2) << fill_prob
              << (pos.hedge_px_override ? " [adverse]" : "")
              << "\n";
}

void ArbPaperExecutor::mm_execute_hedges() {
    const uint64_t now = std::chrono::duration_cast<std::chrono::milliseconds>(
            std::chrono::system_clock::now().time_since_epoch()).count();

    std::vector<MMPosition> due;
    {
        std::lock_guard lk(mtx_);
        auto it = mm_positions_.begin();
        while (it != mm_positions_.end()) {
            if (now >= it->hedge_due_ms) {
                due.push_back(*it);
                it = mm_positions_.erase(it);
            } else {
                ++it;
            }
        }
    }
    for (auto& pos : due) {
        mm_execute_hedge(pos);
    }
}

void ArbPaperExecutor::mm_execute_hedge(MMPosition& pos) {
    if (!sharded_engine_) return;
    const uint64_t now = std::chrono::duration_cast<std::chrono::milliseconds>(
            std::chrono::system_clock::now().time_since_epoch()).count();

    auto hbbo = sharded_engine_->get_venue_bbo_full(pos.symbol, pos.hedger_venue.c_str());
    if (hbbo.bid <= 0 || hbbo.ask <= 0) {
        pos.exit_reason = "hedger_no_bbo";
        pos.hedge_ms = now;
        pos.hedged = true;
        {
            std::lock_guard lk(mtx_);
            mm_stats_.hedge_failed++;
        }
        mm_persist(pos);
        return;
    }

    const double hedge_top_liq = std::min(hbbo.bid * hbbo.bid_size,
                                          hbbo.ask * hbbo.ask_size);
    const double hedge_bbo_px = (pos.direction > 0) ? hbbo.bid : hbbo.ask;

    thread_local std::mt19937 rng{std::random_device{}()};
    auto hedge_fill = model_taker_execution(
            hedge_bbo_px, hedge_top_liq, pos.entry_filled_usd,
            -pos.direction,
            cfg_.dir_exit_slippage_base_bps,
            cfg_.dir_max_fill_multiplier,
            cfg_.mm_reject_prob,
            rng);

    if (hedge_fill.rejected) {
        // forced fill с worst-case slippage (как в exit-логике directional)
        pos.hedge_px = (pos.direction > 0)
                       ? hedge_bbo_px * (1.0 - 0.002)
                       : hedge_bbo_px * (1.0 + 0.002);
        pos.hedge_slippage_bps = 20.0;
        pos.hedge_fill_ratio = 1.0;
        pos.exit_reason = "hedge_reject_forced";
    } else {
        pos.hedge_px = hedge_fill.fill_px;
        pos.hedge_slippage_bps = hedge_fill.slippage_bps;
        pos.hedge_fill_ratio = hedge_fill.fill_ratio;
        pos.exit_reason = "hedged";
    }



    pos.hedged = true;
    pos.hedge_ms = now;
// ═══ REALISM: применить adverse shift (если назначен) ═══
    if (pos.hedge_px_override) {
        if (pos.direction > 0) {
            // LONG → hedge sells → цена хуже (ниже)
            pos.hedge_px *= (1.0 - pos.adverse_shift_bps / 10000.0);
        } else {
            // SHORT → hedge buys → цена хуже (выше)
            pos.hedge_px *= (1.0 + pos.adverse_shift_bps / 10000.0);
        }
    }
    // Gross PnL
    double gross_pnl_bps = 0.0;
    if (pos.direction > 0) {
        gross_pnl_bps = (pos.hedge_px - pos.entry_px) / pos.entry_px * 10000.0;
    } else {
        gross_pnl_bps = (pos.entry_px - pos.hedge_px) / pos.entry_px * 10000.0;
    }
    const double fee_cost_bps = cfg_.mm_taker_fee_bps + cfg_.mm_maker_fee_bps;
    pos.realized_pnl_bps = gross_pnl_bps - fee_cost_bps;
    pos.realized_pnl_usd = pos.realized_pnl_bps / 10000.0 * pos.entry_filled_usd;

    {
        std::lock_guard lk(mtx_);
        mm_stats_.hedged++;
        mm_stats_.pnl_bps_sum += pos.realized_pnl_bps;
        mm_stats_.pnl_usd_sum += pos.realized_pnl_usd;
        if (pos.realized_pnl_bps > 0) mm_stats_.profitable++;
    }

    mm_persist(pos);

    std::cout << "[MM-CLOSE] " << pos.symbol
              << " dir=" << pos.direction
              << " entry=" << pos.entry_px
              << " hedge=" << pos.hedge_px
              << " pnl=" << std::setprecision(2) << pos.realized_pnl_bps << "bps"
              << " $" << pos.realized_pnl_usd
              << " slip=" << pos.hedge_slippage_bps << "bps"
              << " reason=" << pos.exit_reason
              << " dur=" << (now - pos.entry_ms) << "ms\n";
}

std::string ArbPaperExecutor::mm_select_hedger(
        const std::string& symbol, const std::string& maker_venue, int direction) {
    if (!sharded_engine_) return "";
    const char* venues[] = {"binance", "bybit", "okx", "bingx", "htx", "bitunix"};
    std::string best;
    double best_px = (direction > 0) ? -1.0 : 1e18;
    for (const char* v : venues) {
        if (maker_venue == v) continue;
        auto [b, a] = sharded_engine_->get_venue_bbo(symbol, v);
        if (b <= 0 || a <= 0) continue;
        double px = (direction > 0) ? b : a;
        if (direction > 0) {
            if (px > best_px) { best_px = px; best = v; }
        } else {
            if (px < best_px) { best_px = px; best = v; }
        }
    }
    return best;
}

void ArbPaperExecutor::mm_persist(const MMPosition& pos) {
    std::lock_guard<std::mutex> lk(db_conn_mtx_);
    ensure_connection_locked();
    if (!conn_ || !conn_->is_open()) return;
    try {
        pqxx::work txn(*conn_);
        txn.exec(
                "INSERT INTO mm_paper_trades "
                "(symbol, maker_venue, hedger_venue, oracle_venue, direction, "
                " entry_px, entry_size_usd, entry_filled_usd, entry_fill_ratio, entry_ms, "
                " hedge_px, hedge_slippage_bps, hedge_ms, hedge_duration_ms, "
                " realized_pnl_bps, realized_pnl_usd, maker_fee_bps, taker_fee_bps, "
                " oracle_mid_at_entry, exit_reason) "
                "VALUES ($1,$2,$3,$4,$5, $6,$7,$8,$9,$10, $11,$12,$13,$14, $15,$16,$17,$18, $19,$20)",
                pqxx::params{
                        pos.symbol, pos.maker_venue, pos.hedger_venue, pos.oracle_venue, pos.direction,
                        pos.entry_px, pos.entry_size_usd, pos.entry_filled_usd, pos.entry_fill_ratio, (long)pos.entry_ms,
                        pos.hedge_px, pos.hedge_slippage_bps, (long)pos.hedge_ms, (long)(pos.hedge_ms - pos.entry_ms),
                        pos.realized_pnl_bps, pos.realized_pnl_usd, cfg_.mm_maker_fee_bps, cfg_.mm_taker_fee_bps,
                        pos.oracle_mid_at_entry, pos.exit_reason
                });
        txn.commit();
    } catch (const std::exception& e) {
        std::cerr << "[MM-PERSIST-ERR] " << e.what() << "\n";
    }
}
