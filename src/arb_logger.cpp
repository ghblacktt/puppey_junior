#include "arb_logger.h"
#include <iostream>

ArbLogger::ArbLogger(net::io_context& ioc, const std::string& pg_conn_str)
        : ioc_(ioc), pg_conn_str_(pg_conn_str) {
    buffer_.reserve(8192);
    last_seen_.reserve(4096);
    try {
        conn_ = std::make_shared<pqxx::connection>(pg_conn_str_);
        std::cout << "[ArbLogger] PG connected\n";
    } catch (const std::exception& e) {
        std::cerr << "[ArbLogger] PG connect failed: " << e.what() << "\n";
    }
}

ArbLogger::~ArbLogger() { stop(); }

void ArbLogger::start() {
    if (running_.exchange(true)) return;
    writer_thread_ = std::thread([this] { writer_loop(); });
    std::cout << "[ArbLogger] writer thread started\n";
}

void ArbLogger::stop() {
    if (!running_.exchange(false)) return;
    cv_.notify_all();
    if (writer_thread_.joinable()) writer_thread_.join();
    std::cout << "[ArbLogger] stopped. recorded=" << total_recorded_.load()
              << " flushed="  << total_flushed_.load()
              << " dropped="  << total_dropped_.load() << "\n";
}

// ─────────── FAST PATH: вызывается из check_arb_pairs ───────────
void ArbLogger::record(const Opportunity& opp) {
    const uint64_t key =
            std::hash<std::string>{}(opp.symbol)
            ^ (static_cast<uint64_t>(opp.direction)        << 16)
            ^ (static_cast<uint64_t>(opp.leader_venue[0])  << 24)
            ^ (static_cast<uint64_t>(opp.follower_venue[0])<< 32);
    std::function<void(const Opportunity&)> cb_copy;
    bool notify = false;
    {
        std::lock_guard<std::mutex> lk(mtx_);

        auto it = last_seen_.find(key);
        if (it != last_seen_.end() && opp.detected_ms - it->second < 500) {
            return;  // dedup
        }
        last_seen_[key] = opp.detected_ms;
        if (last_seen_.size() > 20'000) last_seen_.clear();

        if (buffer_.size() >= kMaxBuffer) {
            total_dropped_.fetch_add(1, std::memory_order_relaxed);
            return;
        }
        buffer_.push_back(opp);
        total_recorded_.fetch_add(1, std::memory_order_relaxed);

        notify = (buffer_.size() >= kFlushThreshold);
        cb_copy = record_cb_;
    }
    if (cb_copy) cb_copy(opp);
    if (notify) cv_.notify_one();

    // Колбэк — ВНЕ главного мьютекса. Он должен быть быстрым и thread-safe.
    if (record_cb_) record_cb_(opp);
}

// ─────────── WRITER THREAD ───────────
void ArbLogger::writer_loop() {
    while (running_.load(std::memory_order_acquire)) {
        std::vector<Opportunity> batch;
        {
            std::unique_lock<std::mutex> lk(mtx_);
            cv_.wait_for(lk, kMaxWait, [this] {
                return !running_.load(std::memory_order_relaxed)
                       || buffer_.size() >= kFlushThreshold;
            });
            if (buffer_.empty()) {
                if (!running_.load(std::memory_order_relaxed)) break;
                continue;
            }
            batch.swap(buffer_);
        }
        flush_to_pg(batch);
    }

    // final flush
    std::vector<Opportunity> batch;
    {
        std::lock_guard<std::mutex> lk(mtx_);
        batch.swap(buffer_);
    }
    if (!batch.empty()) flush_to_pg(batch);
}

void ArbLogger::flush_to_pg(std::vector<Opportunity>& batch) {
    if (batch.empty()) return;

    if (!conn_ || !conn_->is_open()) {
        try {
            conn_ = std::make_shared<pqxx::connection>(pg_conn_str_);
        } catch (const std::exception& e) {
            std::cerr << "[ArbLogger] reconnect failed: " << e.what() << "\n";
            std::lock_guard<std::mutex> lk(mtx_);
            if (buffer_.size() + batch.size() <= kMaxBuffer)
                buffer_.insert(buffer_.end(), batch.begin(), batch.end());
            else
                total_dropped_.fetch_add(batch.size(), std::memory_order_relaxed);
            return;
        }
    }

    try {
        pqxx::work txn(*conn_);

        // raw_table(tx, path, columns) — столбцы одной строкой, без векторных контейнеров
        auto stream = pqxx::stream_to::raw_table(
                txn,
                "mm_arb_opportunities",
                "symbol, direction, leader_venue, follower_venue, "
                "leader_bid, leader_ask, follower_bid, follower_ask, "
                "spread_bps, fee_bps, net_edge_bps, detected_ms, "
                "duration_ms, fresh_duration_ms, leader_age_ms, follower_age_ms, lag_ms, "
                "is_persistent, suspicious, "
                "leader_ts_local_ms, follower_ts_local_ms"
        );

        for (auto& o : batch) {
            stream.write_values(
                    o.symbol, o.direction, o.leader_venue, o.follower_venue,
                    o.leader_bid, o.leader_ask, o.follower_bid, o.follower_ask,
                    o.spread_bps, o.fee_bps, o.net_edge_bps,
                    static_cast<long>(o.detected_ms),
                    static_cast<long>(o.duration_ms),
                    static_cast<long>(o.fresh_duration_ms),   // ← NEW
                    static_cast<long>(o.leader_age_ms),       // ← NEW
                    static_cast<long>(o.follower_age_ms),     // ← NEW
                    static_cast<long>(o.lag_ms),              // ← NEW
                    o.is_persistent, o.suspicious,
                    static_cast<long>(o.leader_ts_local_ms),
                    static_cast<long>(o.follower_ts_local_ms));
        }
        stream.complete();
        txn.commit();
        total_flushed_.fetch_add(batch.size(), std::memory_order_relaxed);
    } catch (const std::exception& e) {
        std::cerr << "[ArbLogger] flush error: " << e.what()
                  << " (batch=" << batch.size() << ")\n";
        conn_.reset();
        std::lock_guard<std::mutex> lk(mtx_);
        if (buffer_.size() + batch.size() <= kMaxBuffer)
            buffer_.insert(buffer_.end(), batch.begin(), batch.end());
        else
            total_dropped_.fetch_add(batch.size(), std::memory_order_relaxed);
    }
}
