#pragma once
#include <boost/asio.hpp>
#include <pqxx/pqxx>
#include <memory>
#include <mutex>
#include <string>
#include <vector>
#include <functional>

namespace net = boost::asio;
struct Opportunity {
    std::string symbol;
    int         direction;
    std::string leader_venue;
    std::string follower_venue;
    double      leader_bid;
    double      leader_ask;
    double      follower_bid;
    double      follower_ask;
    double      spread_bps;
    double      fee_bps;
    double      net_edge_bps;
    uint64_t    detected_ms;
    uint64_t    duration_ms      = 0;
    bool        is_persistent    = false;
    bool        suspicious       = false;
    uint64_t    leader_ts_local_ms   = 0;   // ← NEW
    uint64_t    follower_ts_local_ms = 0;   // ← NEW
    uint64_t fresh_duration_ms = 0; // ← NEW: непрерывная свежесть обеих сторон
    uint64_t leader_age_ms      = 0; // ← NEW: возраст leader на момент detected
    uint64_t follower_age_ms    = 0; // ← NEW: возраст follower на момент detected
    int64_t  lag_ms             = 0; // ← NEW: follower_ts - leader_ts (может быть <0)
};


class ArbLogger {
public:
    ArbLogger(net::io_context& ioc, const std::string& pg_conn_str);
    ~ArbLogger();
    using Opportunity = ::Opportunity;
    void start();
    void stop();
    void record(const Opportunity& opp);

    void set_record_cb(std::function<void(const Opportunity&)> cb) {
        std::lock_guard<std::mutex> lk(mtx_);
        record_cb_ = std::move(cb);
    }
    void set_record_callback(std::function<void(const Opportunity&)> cb) {
        set_record_cb(std::move(cb));
    }

    uint64_t total_recorded() const { return total_recorded_.load(std::memory_order_relaxed); }
    uint64_t total_flushed()  const { return total_flushed_.load(std::memory_order_relaxed); }
    uint64_t total_dropped()  const { return total_dropped_.load(std::memory_order_relaxed); }
    size_t   pending()        const {
        std::lock_guard<std::mutex> lk(mtx_);
        return buffer_.size();
    }

private:
    void writer_loop();
    void flush_to_pg(std::vector<Opportunity>& batch);

    // ——— immutable after ctor ———
    net::io_context& ioc_;            // больше не используется для flush, оставлен для API
    std::string pg_conn_str_;

    // ——— writer thread only ———
    std::shared_ptr<pqxx::connection> conn_;

    // ——— shared ———
    mutable std::mutex mtx_;
    std::condition_variable cv_;
    std::vector<Opportunity> buffer_;
    std::unordered_map<uint64_t, uint64_t> last_seen_;

    std::thread writer_thread_;
    std::atomic<bool> running_{false};

    std::atomic<uint64_t> total_recorded_{0};
    std::atomic<uint64_t> total_flushed_{0};
    std::atomic<uint64_t> total_dropped_{0};

    std::function<void(const Opportunity&)> record_cb_;

    static constexpr size_t kMaxBuffer      = 200'000;
    static constexpr size_t kFlushThreshold = 2'000;
    static constexpr auto   kMaxWait        = std::chrono::milliseconds(50);
};