#pragma once
#include <atomic>
#include <chrono>
#include <cstdint>
#include <deque>
#include <string>
#include <unordered_map>
#include <utility>
#include <vector>
#include "arb_logger.h"

class CrossVenueSignalEngine {
public:
    struct Config {
        double ofi_weight          = 0.0;   // было 1.0
        double bybit_flow_weight   = 0.3;   // было 3.0
        double bitunix_flow_weight = 1.0;   // было 1.5
        double return_weight       = 0.05;   // было 1.0
        double   max_skew_bps        = 3.0;
        double   flow_min_abs        = 0.10;
        uint64_t flow_window_ms      = 2000;      // ← было 500
        size_t   flow_min_trades     = 5;         // ← NEW
        double   ofi_clamp           = 3.0;
        size_t   ofi_window          = 20;
        size_t   delta_window        = 100;
        double   ret_clamp = 4.0;
        // ─── Arb detection (Phase 1) ───
        double arb_round_trip_fee_bps = 22.0;   // Bybit taker 5.5 + hedge taker 5.5
        // Конфиг (в Config struct):
        double directional_min_move_bps = 5.0;   // trigger при > 5 bps move
        uint64_t directional_window_ms = 500;
        double   ll_cusum_k_bps        = 0.3;    // reference, half of min-detectable
        double   ll_cusum_h_bps        = 3.0;    // fire threshold
        double   ll_composite_threshold = 1.5;   // composite signal threshold
        double ll_bucket_ms          = 100;     // aggregation window
        uint64_t ll_cooldown_ms        = 200;    // между fires
        double   ll_micro_weight       = 0.5;
        double   ll_ofi_weight         = 0.3;
        double   ll_flow_weight        = 0.2;
        double   ll_min_final_move_bps = 8.0;    // final sanity: cumulative move
        size_t   ll_micro_window_ms    = 200;    // mid_history retention
        size_t   ll_bucket_history     = 20;
        double arb_okx_round_trip_fee_bps = 10.0;
        double ll_okx_cusum_k_bps         = 0.3;
        double ll_okx_cusum_h_bps         = 3.0;
        double ll_okx_min_final_move_bps  = 8.0;
        double arb_min_net_edge_bps   = 5.0;

        // ── Leader detection ──
        double   leader_min_move_bps    = 10.0;   // порог значимости move
        uint64_t leader_event_window_ms = 500;    // окно кластеризации событий
        size_t   leader_event_history   = 200;    // rolling history
        size_t   leader_min_events      = 10;     // минимум событий для уверенности
        double   leader_min_confidence  = 0.20;   // min wins/total для "confident leader"

        double flow_min_imbalance_abs = 0.3;   // порог значимости |imbalance|
    };
    struct TradeFlow {
        std::deque<std::pair<uint64_t, double>> trades;
        double   buy_vol   = 0.0;
        double   sell_vol  = 0.0;
        uint64_t window_ms = 500;
        size_t   min_trades = 5;   // ← NEW

        void set_window(uint64_t w) { window_ms = w; }
        void set_min_trades(size_t n) { min_trades = n; }

        void add(uint64_t ts, double size, bool is_buy_aggressor);
        void prune(uint64_t now);

        double imbalance() const {
            if (trades.size() < min_trades) return 0.0;   // ← NEW: фильтр шума
            double tot = buy_vol + sell_vol;
            if (tot < 1e-9) return 0.0;
            return (buy_vol - sell_vol) / tot;
        }
    };

    struct BidAskSample {
        uint64_t ts_ms;
        double bid;
        double ask;
    };

    struct VenueState {
        // Базовый стакан
        double bid = 0.0, ask = 0.0;
        double bid_size = 0.0, ask_size = 0.0;
        uint64_t ts_ms = 0;
        double microprice = 0.0;
        std::deque<BidAskSample> samples;

        // === Аналитика для роли ЛИДЕРА (Oracle) ===
        std::deque<std::pair<uint64_t, double>> mid_history;
        double last_mid_for_sigma = 0.0;
        std::deque<double> mid_returns_bps;
        double current_sigma_bps = 0.0;

        struct DepthStats {
            double prev_bid_price = 0.0, prev_ask_price = 0.0;
            double prev_bid_size = 0.0, prev_ask_size = 0.0;
            double bid_depth_decrease_usd = 0.0;
            double ask_depth_decrease_usd = 0.0;
        } depth_stats;

        struct TradeSignal {
            double aggressive_buy_usd = 0.0;
            double aggressive_sell_usd = 0.0;
        } trade_signal;

        struct CusumState {
            uint64_t last_fire_ms = 0;
            uint64_t last_bucket_ms = 0;
        } cusum;

        // OFI буфер (универсальный)
        double last_bid = 0.0, last_ask = 0.0;
        double last_bid_sz = 0.0, last_ask_sz = 0.0;
        std::deque<double> ofi_buf;
    };

    // ═══════════════════════════════════════════════════════════════
// Toxic v2 data structures
// ═══════════════════════════════════════════════════════════════

// Multi-horizon OFI — exponential moving average of per-tick OFI
// at 3 time horizons. Более чувствительно чем фиксированный window.
    struct MultiHorizonOFI {
        double ema_500ms = 0.0;
        double ema_2s    = 0.0;
        double ema_10s   = 0.0;
        uint64_t last_update_ms = 0;

        void update(double ofi_tick, uint64_t ts_ms) {
            if (last_update_ms == 0) {
                ema_500ms = ema_2s = ema_10s = ofi_tick;
                last_update_ms = ts_ms;
                return;
            }
            double dt = static_cast<double>(ts_ms - last_update_ms);
            if (dt <= 0) return;
            auto alpha = [](double dt, double tau) { return 1.0 - std::exp(-dt / tau); };
            double a500 = alpha(dt, 500.0);
            double a2s  = alpha(dt, 2000.0);
            double a10s = alpha(dt, 10000.0);
            ema_500ms = ema_500ms * (1.0 - a500) + ofi_tick * a500;
            ema_2s    = ema_2s    * (1.0 - a2s)  + ofi_tick * a2s;
            ema_10s   = ema_10s   * (1.0 - a10s) + ofi_tick * a10s;
            last_update_ms = ts_ms;
        }

        // +1 = all three aligned positive, -1 = all negative, 0 = mixed
        int alignment() const {
            if (ema_500ms > 0 && ema_2s > 0 && ema_10s > 0) return +1;
            if (ema_500ms < 0 && ema_2s < 0 && ema_10s < 0) return -1;
            return 0;
        }

        // min |ema| if aligned, else 0
        double magnitude() const {
            if (alignment() == 0) return 0.0;
            return std::min({std::abs(ema_500ms), std::abs(ema_2s), std::abs(ema_10s)});
        }
    };

// Rolling depth decay — сколько USD ликвидности "съели" на топе,
// при неизменной цене (агрессор бьёт в топ, но пока не двигает цену).
    struct DepthDecayTracker {
        double prev_bid_price = 0.0, prev_bid_size = 0.0;
        double prev_ask_price = 0.0, prev_ask_size = 0.0;
        std::deque<std::pair<uint64_t, double>> bid_events;
        std::deque<std::pair<uint64_t, double>> ask_events;
        uint64_t window_ms = 2000;

        void update(uint64_t ts, double bid, double ask, double bid_sz, double ask_sz) {
            if (prev_bid_price > 0.0) {
                if (std::abs(ask - prev_ask_price) < 0.0001 * ask) {
                    double dd = prev_ask_size - ask_sz;
                    if (dd > 0) ask_events.emplace_back(ts, dd * ask);
                }
                if (std::abs(bid - prev_bid_price) < 0.0001 * bid) {
                    double dd = prev_bid_size - bid_sz;
                    if (dd > 0) bid_events.emplace_back(ts, dd * bid);
                }
            }
            prev_bid_price = bid; prev_bid_size = bid_sz;
            prev_ask_price = ask; prev_ask_size = ask_sz;
            prune(ts);
        }

        void prune(uint64_t now) {
            while (!bid_events.empty() && now - bid_events.front().first > window_ms)
                bid_events.pop_front();
            while (!ask_events.empty() && now - ask_events.front().first > window_ms)
                ask_events.pop_front();
        }

        double bid_decay_usd_per_sec() const {
            if (bid_events.empty()) return 0.0;
            uint64_t now = bid_events.back().first;
            double total = 0.0;
            for (const auto& e : bid_events) {
                if (now - e.first > window_ms) break;
                total += e.second;
            }
            return total / (window_ms / 1000.0);
        }

        double ask_decay_usd_per_sec() const {
            if (ask_events.empty()) return 0.0;
            uint64_t now = ask_events.back().first;
            double total = 0.0;
            for (const auto& e : ask_events) {
                if (now - e.first > window_ms) break;
                total += e.second;
            }
            return total / (window_ms / 1000.0);
        }
    };

// Per-tick OFI tracker (для unified OFI computation across all venues)
    struct OFITracker {
        double last_bid = 0.0, last_ask = 0.0;
        double last_bid_size = 0.0, last_ask_size = 0.0;

        double compute_tick(double bid, double ask, double bid_sz, double ask_sz) {
            double ofi = 0.0;
            if (last_bid > 0.0) {
                if (bid >= last_bid) ofi += (bid_sz - last_bid_size);
                else                  ofi -= last_bid_size;
                if (ask <= last_ask) ofi -= (ask_sz - last_ask_size);
                else                  ofi += last_ask_size;
            }
            last_bid = bid; last_ask = ask;
            last_bid_size = bid_sz; last_ask_size = ask_sz;
            double norm = std::max(1.0, (bid_sz + ask_sz) / 2.0);
            return ofi / norm;
        }
    };

// Convenience result type for ArbPaperExecutor
    struct VenueToxicFeatures {
        MultiHorizonOFI mh_ofi;
        double bid_depth_decay_per_sec = 0.0;
        double ask_depth_decay_per_sec = 0.0;
    };

    struct SymbolState {
        std::deque<std::pair<uint64_t, double>> mid_history;
        std::deque<double> delta_buf;
        std::deque<double> ofi_buf;

        double microprice_bybit    = 0.0;
        double microprice_bitunix  = 0.0;
        double last_mid_bybit      = 0.0;
        double delta_baseline      = 0.0;

        double last_bid = 0.0, last_ask = 0.0;
        double last_bid_size = 0.0, last_ask_size = 0.0;

        TradeFlow bybit_flow;
        TradeFlow bitunix_flow;
        TradeFlow bingx_flow;
        struct BidAskSample {
            uint64_t ts_ms;
            double bid, ask;
        };
        // Binance state
        double binance_bid      = 0.0;
        double binance_ask      = 0.0;
        double binance_bid_size = 0.0;
        double binance_ask_size = 0.0;
        uint64_t binance_ts_ms  = 0;

        // Bitunix (отдельно от microprice, для spread)
        double bitunix_bid      = 0.0;
        double bitunix_ask      = 0.0;
        double bitunix_bid_size = 0.0;
        double bitunix_ask_size = 0.0;
        uint64_t bitunix_ts_ms  = 0;

        // Bybit (для spread)
        double bybit_bid        = 0.0;
        double bybit_ask        = 0.0;
        double bybit_bid_size   = 0.0;
        double bybit_ask_size   = 0.0;

        // ─── BingX ───
        double   bingx_bid       = 0.0;
        double   bingx_ask       = 0.0;
        double   bingx_bid_size  = 0.0;
        double   bingx_ask_size  = 0.0;
        uint64_t bingx_ts_ms     = 0;
        std::deque<BidAskSample> bingx_samples;
// ─── HTX ───
        double   htx_bid       = 0.0;
        double   htx_ask       = 0.0;
        double   htx_bid_size  = 0.0;
        double   htx_ask_size  = 0.0;
        uint64_t htx_ts_ms     = 0;
        std::deque<BidAskSample> htx_samples;
        uint64_t bybit_ts_ms    = 0;
        std::unordered_map<uint32_t, uint64_t> last_logged_ms;
        static constexpr size_t kMaxVenues = 5;
        static constexpr size_t kArbTrackCount = kMaxVenues * kMaxVenues * 2;
        TradeFlow htx_flow;
        struct ArbTrack {
            uint64_t first_seen_ms = 0;
            uint64_t last_seen_ms  = 0;
            uint64_t fresh_first_seen_ms = 0;
            uint64_t last_fresh_ms       = 0;
        };
        std::array<ArbTrack, kArbTrackCount> arb_tracks;

        std::deque<BidAskSample> bybit_samples;
        std::deque<BidAskSample> binance_samples;
        std::deque<BidAskSample> bitunix_samples;
        uint64_t last_trade_ms = 0;

        double last_binance_mid = 0.0;
        uint64_t last_binance_move_ms = 0;
        double last_binance_move_bps = 0.0;
        double binance_microprice = 0.0;
        std::deque<std::pair<uint64_t,double>> binance_mid_history;   // (ts, micro)
        std::deque<double> binance_ofi_buf;                           // smoothed OFI
        TradeFlow binance_flow;                                       // trade imbalance

        // Для compute_binance_ofi (независимый от bybit state)
        double binance_last_bid = 0.0;
        double binance_last_ask = 0.0;
        double binance_last_bid_sz = 0.0;
        double binance_last_ask_sz = 0.0;

        // ═══ CUSUM state ═══
        struct CusumState {
            double cusum_up   = 0.0;
            double cusum_down = 0.0;
            double prev_bucket_micro = 0.0;
            uint64_t last_bucket_ms  = 0;
            uint64_t last_fire_ms    = 0;
        };
        CusumState cusum;

        // ═══ Bucket delta history (для cumulative move при fire) ═══
        std::deque<double> binance_bucket_deltas;

        struct TradeSignal {
            double aggressive_buy_usd = 0.0;
            double aggressive_sell_usd = 0.0;
        };
        TradeSignal binance_trade_signal;

        // ═══ НОВОЕ: Executable depth tracking ═══
        struct DepthStats {
            double prev_bid_size = 0.0;
            double prev_ask_size = 0.0;
            double prev_bid_price = 0.0;
            double prev_ask_price = 0.0;
            double ask_depth_decrease_usd = 0.0;
            double bid_depth_decrease_usd = 0.0;
        };
        DepthStats binance_depth_stats;
        // Для расчета волатильности (sigma)
        std::deque<double> mid_returns_bps;
        double current_sigma_bps = 0.0;
        double last_mid_for_sigma = 0.0;
        // OKX
        double   okx_bid       = 0.0;
        double   okx_ask       = 0.0;
        double   okx_bid_size  = 0.0;
        double   okx_ask_size  = 0.0;
        uint64_t okx_ts_ms     = 0;
        std::deque<BidAskSample> okx_samples;
        // ═══ OKX — параллельный oracle state ═══
        double okx_microprice    = 0.0;
        std::deque<std::pair<uint64_t,double>> okx_mid_history;
        std::deque<double> okx_ofi_buf;
        double okx_last_bid      = 0.0, okx_last_ask      = 0.0;
        double okx_last_bid_sz   = 0.0, okx_last_ask_sz   = 0.0;

        TradeFlow okx_flow;

        struct OkxTradeSignal {
            double aggressive_buy_usd  = 0.0;
            double aggressive_sell_usd = 0.0;
        } okx_trade_signal;

        struct OkxDepthStats {
            double prev_bid_size = 0.0, prev_ask_size = 0.0;
            double prev_bid_price = 0.0, prev_ask_price = 0.0;
            double ask_depth_decrease_usd = 0.0;
            double bid_depth_decrease_usd = 0.0;
        } okx_depth_stats;

        struct OkxCusumState {
            double   cusum_up = 0.0;
            double   cusum_down = 0.0;
            double   prev_bucket_micro = 0.0;
            uint64_t last_bucket_ms = 0;
            uint64_t last_fire_ms   = 0;
        } okx_cusum;

        std::vector<VenueState> venues;

        // ═══ Toxic v2 per-venue arrays ═══
// Индексируются по venue_id: 0=binance, 1=bybit, 2=bitunix, 3=okx, 4=bingx, 5=htx
        std::array<MultiHorizonOFI, 6>    mh_ofi;
        std::array<DepthDecayTracker, 6>  depth_decay;
        std::array<OFITracker, 6>         ofi_tracker;
    };



    size_t queue_depth() const;
    std::pair<double,double> get_venue_bbo(
            const std::string& symbol,
            const char* venue) const;

    struct VenueBBOFull {
        double bid = 0.0, ask = 0.0;
        double bid_size = 0.0, ask_size = 0.0;
        uint64_t ts_ms = 0;
    };
    VenueBBOFull get_venue_bbo_full(const std::string& symbol,
                                    const char* venue) const;

    struct SpreadCheck {
        double   spread_bps     = 0.0;
        bool     valid          = false;
        uint64_t bybit_age_ms   = 0;
        uint64_t binance_age_ms = 0;
        double mid_price  = 0.0;
        double bid_size   = 0.0;
        double ask_size   = 0.0;
        uint64_t leader_ts_ms = 0;
        uint64_t follower_ts_ms = 0;
        uint64_t leader_age_ms = 0;
        uint64_t follower_age_ms = 0;
    };

    SpreadCheck get_spread_with_freshness(
            const std::string& symbol, int direction,
            uint64_t exec_at_ms,
            uint64_t leader_max_age_ms, uint64_t follower_max_age_ms,
            const std::string& leader_venue,
            const std::string& follower_venue) const;

    struct Signal {
        double target_skew_bps        = 0.0;
        double delta_bps              = 0.0;
        double delta_baseline_bps     = 0.0;
        double ofi_bybit              = 0.0;
        double ret_500ms_bybit        = 0.0;
        double microprice_bybit       = 0.0;
        double microprice_bitunix     = 0.0;
        double bybit_flow_imbalance   = 0.0;
        double bitunix_flow_imbalance = 0.0;
        double flow_component_bps     = 0.0;
        double cross_skew_bps         = 0.0;
        size_t bybit_flow_count   = 0;
        size_t bitunix_flow_count = 0;
    };

    CrossVenueSignalEngine();
    explicit CrossVenueSignalEngine(const Config& cfg);

    // Pre-register all symbols at startup. Must be called before on_*/drain/get_signal.
    void set_symbols(const std::vector<std::string>& syms);

    // ── Producers (WS threads): lock-free SPSC enqueue ──
    void on_bybit_book   (const std::string& symbol, double bid, double ask,
                          double bid_size, double ask_size, uint64_t ts_local_ms);
    void on_bybit_trade  (const std::string& symbol, double price, double size,
                          bool is_buyer_maker);
    void on_bitunix_book (const std::string& symbol, double bid, double ask,
                          double bid_size, double ask_size, uint64_t ts_local_ms);
    void on_bitunix_trade(const std::string& symbol, double price, double size,
                          bool is_buyer_maker);

    void on_binance_book (const std::string& symbol, double bid, double ask,
                          double bid_size, double ask_size, uint64_t ts_local_ms);
    void on_binance_trade(const std::string& symbol, double price, double size,
                          bool is_buyer_maker);
    void on_bingx_book(const std::string& symbol, double bid, double ask,
                       double bid_size, double ask_size, uint64_t ts_local_ms);
    void on_bingx_trade(const std::string& symbol, double price, double size,
                        bool is_buyer_maker);
    void set_arb_logger(ArbLogger* logger) { arb_logger_ = logger; }
    void on_htx_book(const std::string& symbol, double bid, double ask,
                     double bid_size, double ask_size, uint64_t ts_local_ms);
    void on_htx_trade(const std::string& symbol, double price, double size,
                      bool is_buyer_maker);
    // ── Consumer (MM tick thread): drain queues, apply to state ──
    void drain(uint64_t now, size_t shard_id = 0);
    // Trade flow imbalance (volume-weighted, не count)
// Возвращает (buy_vol - sell_vol) / (buy_vol + sell_vol + eps) ∈ [-1, 1]
    double get_trade_flow_imbalance(const std::string& symbol, const char* venue) const;

    // ── Consumer (MM tick thread): read snapshot, no lock ──
    Signal get_signal(const std::string& symbol) const;
    // ═══ Toxic v2 getters ═══
    VenueToxicFeatures get_toxic_features(const std::string& symbol, const char* venue) const;
    // ═══ Paper executor: читает текущий spread по символу ═══
// Thread-safety: вызывается из того же ioc, что drain() — race нет.
// Возвращает (spread_bps, is_valid).
    std::pair<double, bool> get_current_spread(
            const std::string& symbol, int direction) const;

    using LeaderMoveCallback = std::function<void(
            const std::string& symbol,
            int source_venue,               // 0=binance, 3=okx — кто был oracle
            double move_bps,
            double oracle_bid, double oracle_ask,
            uint64_t detected_ms)>;

    void set_leader_move_callback(LeaderMoveCallback cb) {
        leader_move_cb_ = std::move(cb);
    }

    double get_follower_toxicity(const std::string& symbol,
                                 const char* follower_venue) const;
    double get_follower_ofi(const std::string& symbol,
                            const char* follower_venue) const;
    double get_current_sigma_bps(const std::string& symbol) const;
    double get_avg_sigma_1m_bps(const std::string& symbol) const;
    void on_okx_book(const std::string& symbol, double bid, double ask,
                     double bid_size, double ask_size, uint64_t ts_local_ms);
    void on_okx_trade(const std::string& symbol, double price, double size,
                      bool is_buyer_maker);
    mutable std::atomic<uint64_t> total_drops_{0};
    uint64_t total_drops() const { return total_drops_.load(std::memory_order_relaxed); }

    struct LeaderStats {
        struct EventRecord {
            uint64_t ts_ms = 0;
            int      first_venue = -1;
            double   move_bps = 0.0;
            uint8_t  active_mask = 0;   // bitmask of venues in this event
        };
        std::deque<EventRecord> recent_events;
        std::array<uint64_t, 6> wins = {};
        std::array<uint64_t, 6> participations = {};
        int    leader_venue = -1;          // -1 = unknown / not enough data
        double leader_confidence = 0.0;
        uint64_t last_compute_ms = 0;
        mutable std::mutex mtx;
    };

// Public API
    void record_move(uint32_t symbol_idx, int venue_id, double move_bps, uint64_t ts_ms);
    std::pair<int, double> get_leader(uint32_t symbol_idx) const;
    std::pair<int, double> get_leader_by_symbol(const std::string& symbol) const;
    std::string dump_leader_stats(uint32_t symbol_idx) const;

private:
    struct CvEvent {
        uint64_t ts_ms;
        double   a, b, c, d;    // book: bid, ask, bid_sz, ask_sz | trade: px, sz, _, _
        uint32_t symbol_idx;
        uint8_t  kind;          // 0 = Book, 1 = Trade
        uint8_t  is_bm;         // is_buyer_maker (trades only)
        uint16_t _pad;
    };
    static_assert(sizeof(CvEvent) <= 64, "CvEvent must fit cache line");
    LeaderMoveCallback leader_move_cb_;
    class SpscQueue {
    public:
        explicit SpscQueue(size_t cap_pow2)
                : buf_(cap_pow2), mask_(cap_pow2 - 1) {}
        bool push(const CvEvent& e) {
            size_t h = head_.load(std::memory_order_relaxed);
            size_t t = tail_.load(std::memory_order_acquire);
            if (h - t >= buf_.size()) {
                last_full_size_.store(h - t, std::memory_order_relaxed);   // ← NEW
                return false;
            }     // full — drop
            buf_[h & mask_] = e;
            head_.store(h + 1, std::memory_order_release);
            return true;
        }
        size_t size_approx() const {
            const size_t h = head_.load(std::memory_order_acquire);
            const size_t t = tail_.load(std::memory_order_acquire);
            return (h >= t) ? (h - t) : 0;
        }
        bool pop(CvEvent& out) {
            size_t t = tail_.load(std::memory_order_relaxed);
            size_t h = head_.load(std::memory_order_acquire);
            if (t == h) return false;                       // empty
            out = buf_[t & mask_];
            tail_.store(t + 1, std::memory_order_release);
            return true;
        }
    private:
        alignas(64) std::atomic<size_t> last_full_size_{0};
        std::vector<CvEvent> buf_;
        size_t mask_;
        alignas(64) std::atomic<size_t> head_{0};
        alignas(64) std::atomic<size_t> tail_{0};
    };


    static uint64_t now_ms();

    void apply_event (const CvEvent&, uint64_t now);
    void apply_book(SymbolState& s, const CvEvent& e, uint64_t now, int venue_id);
    void apply_trade(SymbolState&, const CvEvent&, uint64_t now, int venue_id);

    double compute_microprice   (double bid, double ask, double bs, double as) const;
    double compute_ofi          (SymbolState&, double bid, double ask,
                                 double bid_size, double ask_size);
    double compute_ret_500ms    (const SymbolState&, double cur_mid) const;
    double compute_median_delta (const std::deque<double>&) const;

    Config cfg_;

    SpscQueue bybit_q_;
    SpscQueue bitunix_q_;
    SpscQueue okx_q_;
    SpscQueue bingx_q_;
    SpscQueue htx_q_;
    void check_arb_pairs(SymbolState& s, uint32_t sym_idx, uint64_t now);
    // symbol_idx map: written once in set_symbols(), read-only after.
    // Concurrent const reads are safe — no lock.
    std::unordered_map<std::string, uint32_t> sym_to_idx_;
    std::vector<std::string>   idx_to_sym_;
    std::vector<SymbolState>   states_;    // consumer-only writes

    SpscQueue binance_q_;
// Binance-specific OFI (независимый state)
    double compute_binance_ofi(SymbolState& s, double bid, double ask,
                               double bid_size, double ask_size);

// Lead-lag bucket processor — вызывается каждые ll_bucket_ms
    void process_lead_lag_bucket_for_venue(SymbolState& s, uint32_t sym_idx,
                                           uint64_t now_ms, int venue_id);
    // Arb logger
    ArbLogger* arb_logger_ = nullptr;

    // Detection
    void log_arb(uint32_t sym_idx, const std::string& symbol, int direction,
                 const char* leader_venue, double leader_bid, double leader_ask,
                 uint64_t leader_ts_local_ms,
                 const char* follower_venue, double follower_bid, double follower_ask,
                 uint64_t follower_ts_local_ms,
                 double spread_bps, uint64_t now,
                 uint32_t pair_key, bool suspicious);

    std::vector<std::unique_ptr<LeaderStats>> leader_stats_;


};