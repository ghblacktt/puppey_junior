#include "cross_venue_signal.h"
#include <algorithm>
#include <cmath>
#include <iostream>
#include "arb_logger.h"
#include "set"
#include <cstring>
namespace {
// max_age (ms) для конкретной биржи — учитывает частоту обновлений WS-каналов
    uint64_t venue_max_age_ms(const char* venue) {
        if (!venue) return 100;
        if (strcmp(venue, "bingx") == 0) return 300;   // bookTicker: 200ms → даём запас
        if (strcmp(venue, "bitunix") == 0) return 150;
        // bybit, okx, binance — обычно < 50ms, 100 достаточно
        return 100;
    }
}

static int venue_name_to_id(const char* v) {
    if (!v) return -1;
    if (strcmp(v, "binance") == 0) return 0;
    if (strcmp(v, "bybit")   == 0) return 1;
    if (strcmp(v, "bitunix") == 0) return 2;
    if (strcmp(v, "okx")     == 0) return 3;
    if (strcmp(v, "bingx")   == 0) return 4;
    if (strcmp(v, "htx")     == 0) return 5;
    return -1;
}

namespace {
    // Только эти venue_id имеют право быть Oracle (лидерами)
    // 0 = Binance, 1 = Bybit, 3 = OKX
    bool is_valid_oracle(int venue_id) {
        return (venue_id == 0 || venue_id == 1 || venue_id == 3);
    }
}

// ── constants ──
static constexpr size_t kQueueCap = 131072;   // must be pow2

// ── ctor ──
CrossVenueSignalEngine::CrossVenueSignalEngine()
        : CrossVenueSignalEngine(Config{}) {}

CrossVenueSignalEngine::CrossVenueSignalEngine(const Config& cfg)
        : cfg_(cfg),
          bybit_q_(kQueueCap),
          bitunix_q_(kQueueCap),
          binance_q_(kQueueCap),
          okx_q_(kQueueCap),
          bingx_q_(kQueueCap),
          htx_q_(kQueueCap) {}

// ── setup ──
void CrossVenueSignalEngine::set_symbols(const std::vector<std::string>& syms) {
    std::cout << "[ENGINE] set_symbols CALLED with " << syms.size() << " symbols\n"; // <-- ДОБАВИТЬ
    sym_to_idx_.clear();
    idx_to_sym_.clear();
    states_.clear();
    sym_to_idx_.reserve(syms.size());
    idx_to_sym_.reserve(syms.size());
    states_.resize(syms.size());
    leader_stats_.reserve(syms.size());
    for (size_t i = 0; i < syms.size(); ++i) {
        leader_stats_.push_back(std::make_unique<LeaderStats>());
        sym_to_idx_[syms[i]] = static_cast<uint32_t>(i);
        idx_to_sym_.push_back(syms[i]);
        states_[i].bybit_flow.set_window(cfg_.flow_window_ms);
        states_[i].bybit_flow.set_min_trades(cfg_.flow_min_trades);   // ← NEW
        states_[i].bitunix_flow.set_window(cfg_.flow_window_ms);
        states_[i].bitunix_flow.set_min_trades(cfg_.flow_min_trades); // ← NEW
        states_[i].binance_flow.set_window(cfg_.flow_window_ms);
        states_[i].binance_flow.set_min_trades(cfg_.flow_min_trades);
        states_[i].okx_flow.set_window(cfg_.flow_window_ms);
        states_[i].okx_flow.set_min_trades(cfg_.flow_min_trades);
        states_[i].bingx_flow.set_window(cfg_.flow_window_ms);
        states_[i].bingx_flow.set_min_trades(cfg_.flow_min_trades);
        states_[i].htx_flow.set_window(cfg_.flow_window_ms);
        states_[i].htx_flow.set_min_trades(cfg_.flow_min_trades);
    }
}

uint64_t CrossVenueSignalEngine::now_ms() {
    return std::chrono::duration_cast<std::chrono::milliseconds>(
            std::chrono::system_clock::now().time_since_epoch()).count();
}

// ── producers (lock-free enqueue) ──
void CrossVenueSignalEngine::on_bybit_book(
        const std::string& symbol, double bid, double ask,
        double bid_size, double ask_size, uint64_t ts_local_ms) {
    const auto& m = sym_to_idx_;
    auto it = m.find(symbol);
    if (it == m.end()) {
        static std::atomic<int> drop_count{0};
        int c = drop_count.fetch_add(1);
        if (c < 10) { // Покажем только первые 10 раз, чтобы не заспамить лог
            std::cerr << "[ENGINE DROP] Unknown symbol from OKX: '" << symbol
                      << "' (Engine knows " << m.size() << " symbols)\n";
        }
        return;
    }
    CvEvent e{};
    e.ts_ms      = ts_local_ms;   // ← было now_ms()
    e.a = bid; e.b = ask; e.c = bid_size; e.d = ask_size;
    e.symbol_idx = it->second;
    e.kind       = 0;
    if (!bybit_q_.push(e)) {
        auto n = total_drops_.fetch_add(1, std::memory_order_relaxed);
        if ((n & 0xFF) == 0) {
            std::cerr << "[CROSS] bybit queue full this=" << this
                      << " (drops=" << n << " depth=" << bybit_q_.size_approx() << ")\n";
        }
    }
}

void CrossVenueSignalEngine::on_bybit_trade(
        const std::string& symbol, double price, double size, bool is_buyer_maker) {
    const auto& m = sym_to_idx_;
    auto it = m.find(symbol);
    if (it == m.end()) return;
    CvEvent e{};
    e.ts_ms      = now_ms();
    e.a = price; e.b = size;
    e.symbol_idx = it->second;
    e.kind       = 1;
    e.is_bm      = is_buyer_maker ? 1 : 0;
    if (!bybit_q_.push(e)) {
        static std::atomic<uint64_t> drops{0};
        auto n = total_drops_.fetch_add(1, std::memory_order_relaxed);
        if ((n & 0xFF) == 0)
            std::cerr << "[CROSS] bybit trade queue full (drops=" << n << ")\n";
    }
}

void CrossVenueSignalEngine::on_bitunix_book(
        const std::string& symbol, double bid, double ask,
        double bid_size, double ask_size, uint64_t ts_local_ms) {
    const auto& m = sym_to_idx_;
    auto it = m.find(symbol);
    if (it == m.end()) return;
    CvEvent e{};
    e.ts_ms      = ts_local_ms;
    e.a = bid; e.b = ask; e.c = bid_size; e.d = ask_size;
    e.symbol_idx = it->second;
    e.kind       = 0;
    if (!bitunix_q_.push(e)) {
        static std::atomic<uint64_t> drops{0};
        auto n = total_drops_.fetch_add(1, std::memory_order_relaxed);
        if ((n & 0xFF) == 0)
            std::cerr << "[CROSS] bitunix queue full (drops=" << n << ")\n";
    }
}

void CrossVenueSignalEngine::on_bitunix_trade(
        const std::string& symbol, double price, double size, bool is_buyer_maker) {
    const auto& m = sym_to_idx_;
    auto it = m.find(symbol);
    if (it == m.end()) return;
    CvEvent e{};
    e.ts_ms      = now_ms();
    e.a = price; e.b = size;
    e.symbol_idx = it->second;
    e.kind       = 1;
    e.is_bm      = is_buyer_maker ? 1 : 0;
    if (!bitunix_q_.push(e)) {
        static std::atomic<uint64_t> drops{0};
        auto n = total_drops_.fetch_add(1, std::memory_order_relaxed);
        if ((n & 0xFF) == 0)
            std::cerr << "[CROSS] bitunix trade queue full (drops=" << n << ")\n";
    }
}

void CrossVenueSignalEngine::on_okx_book(
        const std::string& symbol, double bid, double ask,
        double bid_size, double ask_size, uint64_t ts_local_ms) {
    const auto& m = sym_to_idx_;
    auto it = m.find(symbol);
    if (it == m.end()) {
        static std::atomic<int> drop_count{0};
        int c = drop_count.fetch_add(1);
        if (c < 10) { // Покажем только первые 10 раз, чтобы не заспамить лог
            std::cerr << "[ENGINE DROP] Unknown symbol from OKX: '" << symbol
                      << "' (Engine knows " << m.size() << " symbols)\n";
        }
        return;
    }
    CvEvent e{};
    e.ts_ms      = ts_local_ms;
    e.a = bid; e.b = ask; e.c = bid_size; e.d = ask_size;
    e.symbol_idx = it->second;
    e.kind       = 0;
    if (!okx_q_.push(e)) {
        auto n = total_drops_.fetch_add(1, std::memory_order_relaxed);
        if ((n & 0xFF) == 0) {
            std::cerr << "[CROSS] okx queue full this=" << this
                      << " (drops=" << n << " depth=" << okx_q_.size_approx() << ")\n";
        }
    }
}

void CrossVenueSignalEngine::on_okx_trade(
        const std::string& symbol, double price, double size, bool is_buyer_maker) {
    const auto& m = sym_to_idx_;
    auto it = m.find(symbol);
    if (it == m.end()) return;
    CvEvent e{};
    e.ts_ms      = now_ms();
    e.a = price; e.b = size;
    e.symbol_idx = it->second;
    e.kind       = 1;
    e.is_bm      = is_buyer_maker ? 1 : 0;
    if (!okx_q_.push(e)) {
        static std::atomic<uint64_t> drops{0};
        auto n = total_drops_.fetch_add(1, std::memory_order_relaxed);
        if ((n & 0xFF) == 0)
            std::cerr << "[CROSS] okx trade queue full (drops=" << n << ")\n";
    }
}

void CrossVenueSignalEngine::on_binance_book(
        const std::string& symbol, double bid, double ask,
        double bid_size, double ask_size, uint64_t ts_local_ms) {
    const auto& m = sym_to_idx_;
    auto it = m.find(symbol);
    if (it == m.end()) return;
    CvEvent e{};
    e.ts_ms      = ts_local_ms;
    e.a = bid; e.b = ask; e.c = bid_size; e.d = ask_size;
    e.symbol_idx = it->second;
    e.kind       = 0;
    if (!binance_q_.push(e)) {
        auto n = total_drops_.fetch_add(1, std::memory_order_relaxed);
        if ((n & 0xFF) == 0) {
            std::cerr << "[CROSS] binance queue full this=" << this
                      << " (drops=" << n << " depth=" << binance_q_.size_approx() << ")\n";
        }
    }
}

void CrossVenueSignalEngine::on_binance_trade(
        const std::string& symbol, double price, double size, bool is_buyer_maker) {
    const auto& m = sym_to_idx_;
    auto it = m.find(symbol);
    if (it == m.end()) return;
    CvEvent e{};
    e.ts_ms      = now_ms();
    e.a = price; e.b = size;
    e.symbol_idx = it->second;
    e.kind       = 1;
    e.is_bm      = is_buyer_maker ? 1 : 0;
    if (!binance_q_.push(e)) {
        static std::atomic<uint64_t> drops{0};
        auto n = total_drops_.fetch_add(1, std::memory_order_relaxed);
        if ((n & 0xFF) == 0)
            std::cerr << "[CROSS] binance trade queue full (drops=" << n << ")\n";
    }
}

void CrossVenueSignalEngine::apply_event(const CvEvent& e, uint64_t now) {
    if (e.symbol_idx >= states_.size()) return;
    auto& s = states_[e.symbol_idx];
    bool is_bybit = (e.kind & 0x80) == 0;   // not used; we tag by queue instead
    // NOTE: apply_book/trade distinguish by venue — we pass a flag.
    // Simpler: drain bybit first, then bitunix — but apply_* needs to know.
    // We use two separate drains; here the caller tells by venue.
    // (see drain_venue() in cpp below — replaced by explicit call)
    (void)s; (void)now;
}

// ── helper implementations ──
void CrossVenueSignalEngine::TradeFlow::add(uint64_t ts, double size, bool is_buy) {
    trades.emplace_back(ts, is_buy ? size : -size);
    if (is_buy) buy_vol += size;
    else        sell_vol += size;
    prune(ts);
}

void CrossVenueSignalEngine::TradeFlow::prune(uint64_t now) {
    while (!trades.empty() && now - trades.front().first > window_ms) {
        double s = trades.front().second;
        if (s > 0) buy_vol  -= s;
        else       sell_vol -= -s;
        trades.pop_front();
    }
}


double CrossVenueSignalEngine::compute_microprice(
        double bid, double ask, double bid_size, double ask_size) const {
    if (bid <= 0.0 || ask <= 0.0) return 0.0;
    double total = bid_size + ask_size;
    if (total <= 0.0) return (bid + ask) / 2.0;
    return (bid * ask_size + ask * bid_size) / total;
}

double CrossVenueSignalEngine::compute_ofi(
        SymbolState& s, double bid, double ask, double bid_size, double ask_size) {
    double ofi = 0.0;
    if (s.last_bid > 0.0) {
        if (bid >= s.last_bid) ofi += (bid_size - s.last_bid_size);
        else                   ofi -= s.last_bid_size;
        if (ask <= s.last_ask) ofi -= (ask_size - s.last_ask_size);
        else                   ofi += s.last_ask_size;
    }
    s.last_bid = bid; s.last_ask = ask;
    s.last_bid_size = bid_size; s.last_ask_size = ask_size;

    double norm = std::max(1.0, (bid_size + ask_size) / 2.0);
    ofi /= norm;
    s.ofi_buf.push_back(ofi);
    while (s.ofi_buf.size() > cfg_.ofi_window) s.ofi_buf.pop_front();

    double sum = 0.0;
    for (double v : s.ofi_buf) sum += v;
    return std::clamp(sum, -cfg_.ofi_clamp, cfg_.ofi_clamp);
}

double CrossVenueSignalEngine::compute_ret_500ms(
        const SymbolState& s, double cur_mid) const {
    if (s.mid_history.empty() || cur_mid <= 0.0) return 0.0;
    uint64_t cutoff = s.mid_history.back().first - 500;
    for (auto it = s.mid_history.rbegin(); it != s.mid_history.rend(); ++it) {
        if (it->first <= cutoff) {
            double old = it->second;
            if (old > 0.0) return (cur_mid - old) / old * 10000.0;
            break;
        }
    }
    return 0.0;
}

double CrossVenueSignalEngine::compute_median_delta(
        const std::deque<double>& buf) const {
    if (buf.empty()) return 0.0;
    std::vector<double> tmp(buf.begin(), buf.end());
    size_t n = tmp.size();
    std::nth_element(tmp.begin(), tmp.begin() + n / 2, tmp.end());
    return tmp[n / 2];
}

void CrossVenueSignalEngine::apply_book(SymbolState& s, const CvEvent& e, uint64_t now, int venue_id) {
    double bid = e.a, ask = e.b, bid_sz = e.c, ask_sz = e.d;
    if (bid <= 0.0 || ask <= 0.0) return;
    double mid = (bid + ask) / 2.0;

    // 1. Гарантируем, что вектор достаточно большой для этого venue_id
    if (venue_id >= s.venues.size()) {
        s.venues.resize(venue_id + 1);
    }

    // 2. Получаем ссылку на состояние КОНКРЕТНОЙ площадки
    auto& v = s.venues[venue_id];

    // 3. Базовое обновление стакана
    v.bid = bid;
    v.ask = ask;
    v.bid_size = bid_sz;
    v.ask_size = ask_sz;
    v.ts_ms = e.ts_ms;
    v.microprice = compute_microprice(bid, ask, bid_sz, ask_sz);

    v.samples.emplace_back(e.ts_ms, mid); // или твой BidAskSample
    while (v.samples.size() > 500) v.samples.pop_front();

    // ========================================================================
    // 4. УНИВЕРСАЛЬНАЯ АНАЛИТИКА ЛИДЕРА (Работает для ВСЕХ venue_id одинаково)
    // ========================================================================

    // А. Расчет текущей волатильности (sigma)
    if (v.last_mid_for_sigma > 0.0) {
        double ret_bps = std::abs((mid - v.last_mid_for_sigma) / v.last_mid_for_sigma * 10000.0);
        v.mid_returns_bps.push_back(ret_bps);
        if (v.mid_returns_bps.size() > 80) v.mid_returns_bps.pop_front();

        double sum = 0.0;
        for (double r : v.mid_returns_bps) sum += r;
        v.current_sigma_bps = sum / v.mid_returns_bps.size();
    }
    v.last_mid_for_sigma = mid;

    // Б. Mid history для cumulative move calculation
    v.mid_history.emplace_back(e.ts_ms, v.microprice);
    while (!v.mid_history.empty() && e.ts_ms - v.mid_history.front().first > cfg_.ll_micro_window_ms) {
        v.mid_history.pop_front();
    }

    // В. Depth decrease (обнаружение съеденной ликвидности)
    if (v.depth_stats.prev_ask_price > 0) {
        if (std::abs(ask - v.depth_stats.prev_ask_price) < 0.0001 * ask) {
            double dd = v.depth_stats.prev_ask_size - ask_sz;
            if (dd > 0) v.depth_stats.ask_depth_decrease_usd += dd * ask;
        }
        if (std::abs(bid - v.depth_stats.prev_bid_price) < 0.0001 * bid) {
            double dd = v.depth_stats.prev_bid_size - bid_sz;
            if (dd > 0) v.depth_stats.bid_depth_decrease_usd += dd * bid;
        }
    }
    v.depth_stats.prev_bid_size = bid_sz;
    v.depth_stats.prev_ask_size = ask_sz;
    v.depth_stats.prev_bid_price = bid;
    v.depth_stats.prev_ask_price = ask;

    // Г. Универсальный OFI (Order Flow Imbalance)
    double ofi = 0.0;
    if (v.last_bid > 0.0) {
        if (bid >= v.last_bid) ofi += (bid_sz - v.last_bid_sz);
        else                   ofi -= v.last_bid_sz;
        if (ask <= v.last_ask) ofi -= (ask_sz - v.last_ask_sz);
        else                   ofi += v.last_ask_sz;
    }
    v.last_bid = bid; v.last_ask = ask;
    v.last_bid_sz = bid_sz; v.last_ask_sz = ask_sz;

    double ofi_norm = std::max(1.0, (bid_sz + ask_sz) / 2.0);
    v.ofi_buf.push_back(ofi / ofi_norm);
    while (v.ofi_buf.size() > cfg_.ofi_window) v.ofi_buf.pop_front();

    // (Опционально: агрегируй OFI в trade_signal здесь, если нужно)

    // Д. Bucket aggregation → fire detection (Теперь для ЛЮБОЙ площадки!)
    if (e.ts_ms - v.cusum.last_bucket_ms >= cfg_.ll_bucket_ms) {
        process_lead_lag_bucket_for_venue(s, e.symbol_idx, e.ts_ms, venue_id);
        v.cusum.last_bucket_ms = e.ts_ms;
    }

    // ========================================================================
    // 4.5. ПОЛНЫЙ МОСТИК СОВМЕСТИМОСТИ (КРИТИЧЕСКИ ВАЖНО ДЛЯ АРБИТРАЖА!)
    // Арбитражный исполнитель (get_spread_with_freshness, get_venue_bbo_full)
    // читает данные ИМЕННО отсюда. Если этого не сделать, ликвидность = 0.
    // ========================================================================

    // Универсальный сэмпл для истории (используем bid/ask, а не mid, как требует BidAskSample)
    v.samples.push_back({e.ts_ms, bid, ask});
    while (v.samples.size() > 500) v.samples.pop_front();

    if (venue_id == 0) { // Binance
        s.binance_bid = bid; s.binance_ask = ask;
        s.binance_bid_size = bid_sz; s.binance_ask_size = ask_sz;
        s.binance_ts_ms = e.ts_ms;
        s.binance_microprice = v.microprice;
        s.binance_samples.push_back({e.ts_ms, bid, ask});
        while (s.binance_samples.size() > 500) s.binance_samples.pop_front();
    }
    else if (venue_id == 1) { // Bybit
        s.bybit_bid = bid; s.bybit_ask = ask;
        s.bybit_bid_size = bid_sz; s.bybit_ask_size = ask_sz;
        s.bybit_ts_ms = e.ts_ms;
        s.microprice_bybit = v.microprice;
        s.bybit_samples.push_back({e.ts_ms, bid, ask});
        while (s.bybit_samples.size() > 500) s.bybit_samples.pop_front();
    }
    else if (venue_id == 2) { // Bitunix
        s.bitunix_bid = bid; s.bitunix_ask = ask;
        s.bitunix_bid_size = bid_sz; s.bitunix_ask_size = ask_sz;
        s.bitunix_ts_ms = e.ts_ms;
        s.microprice_bitunix = v.microprice;
        s.bitunix_samples.push_back({e.ts_ms, bid, ask});
        while (s.bitunix_samples.size() > 500) s.bitunix_samples.pop_front();
    }
    else if (venue_id == 3) { // OKX
        s.okx_bid = bid; s.okx_ask = ask;
        s.okx_bid_size = bid_sz; s.okx_ask_size = ask_sz;
        s.okx_ts_ms = e.ts_ms;
        s.okx_microprice = v.microprice;
        s.okx_samples.push_back({e.ts_ms, bid, ask});
        while (s.okx_samples.size() > 500) s.okx_samples.pop_front();
    }
    else if (venue_id == 4) { // BingX
        s.bingx_bid = bid; s.bingx_ask = ask;
        s.bingx_bid_size = bid_sz; s.bingx_ask_size = ask_sz;
        s.bingx_ts_ms = e.ts_ms;
        s.bingx_samples.push_back({e.ts_ms, bid, ask});
        while (s.bingx_samples.size() > 500) s.bingx_samples.pop_front();
    }
    else if (venue_id == 5) { // HTX
        s.htx_bid = bid; s.htx_ask = ask;
        s.htx_bid_size = bid_sz; s.htx_ask_size = ask_sz;
        s.htx_ts_ms = e.ts_ms;
        s.htx_samples.push_back({e.ts_ms, bid, ask});
        while (s.htx_samples.size() > 500) s.htx_samples.pop_front();
    }

    // ========================================================================
    // 5. Legacy логика (Cross delta), если она тебе всё ещё нужна
    // ========================================================================
    // (Оставил как есть, но в будущем это тоже можно сделать универсальным)
    if (s.venues.size() > 2 && s.venues[1].microprice > 0.0 && s.venues[2].microprice > 0.0) {
        double mid_cross = (s.venues[1].microprice + s.venues[2].microprice) / 2.0;
        if (mid_cross > 0.0) {
            double delta = (s.venues[1].microprice - s.venues[2].microprice) / mid_cross * 10000.0;
            s.delta_buf.push_back(delta);
            while (s.delta_buf.size() > cfg_.delta_window) s.delta_buf.pop_front();
            s.delta_baseline = compute_median_delta(s.delta_buf);
        }
    }

    // ═══ Universal update: multi-horizon OFI + depth decay ═══
// Работает для ВСЕХ venue (индексируется по venue_id).
// Делается независимо от существующих binance/okx специфичных полей.
    {
        double tick_ofi = s.ofi_tracker[venue_id].compute_tick(bid, ask, bid_sz, ask_sz);
        s.mh_ofi[venue_id].update(tick_ofi, e.ts_ms);
        s.depth_decay[venue_id].update(e.ts_ms, bid, ask, bid_sz, ask_sz);
    }
}

void CrossVenueSignalEngine::apply_trade(
        SymbolState& s, const CvEvent& e, uint64_t now, int venue_id) {

    double px = e.a, sz = e.b;
    if (px <= 0 || sz <= 0) return;
    bool is_buy_aggressor = (e.is_bm == 0);

    // 1. Гарантируем, что вектор достаточно большой
    if (venue_id >= s.venues.size()) {
        s.venues.resize(venue_id + 1);
    }
    auto& v = s.venues[venue_id];

    // 2. ГЛАВНОЕ ИСПРАВЛЕНИЕ: пишем в универсальный trade_signal текущего вендора
    double trade_value_usd = px * sz;
    if (is_buy_aggressor) {
        v.trade_signal.aggressive_buy_usd += trade_value_usd;
    } else {
        v.trade_signal.aggressive_sell_usd += trade_value_usd;
    }

    // 3. Оставляем обновление легаси-флоу-трекеров (если они используются в get_signal)
    if      (venue_id == 0) s.binance_flow.add(e.ts_ms, sz, is_buy_aggressor);
    else if (venue_id == 1) s.bybit_flow.add(e.ts_ms, sz, is_buy_aggressor);
    else if (venue_id == 2) s.bitunix_flow.add(e.ts_ms, sz, is_buy_aggressor);
    else if (venue_id == 3) s.okx_flow.add(e.ts_ms, sz, is_buy_aggressor);
    else if (venue_id == 4) s.bingx_flow.add(e.ts_ms, sz, is_buy_aggressor);
    else if (venue_id == 5) s.htx_flow.add(e.ts_ms, sz, is_buy_aggressor);

    (void)now;
}

// ── drain split by venue ──
void CrossVenueSignalEngine::drain(uint64_t now, size_t shard_id) {
    auto t_start = std::chrono::steady_clock::now();

    static thread_local std::vector<uint8_t> seen;
    if (seen.size() < states_.size()) {
        seen.resize(states_.size(), 0);
    }

    static thread_local std::vector<uint32_t> touched;
    touched.clear();

    auto add_touched = [&](uint32_t idx) {
        if (seen[idx]) return;
        seen[idx] = 1;
        touched.push_back(idx);
    };

    CvEvent e;
    int popped = 0;

    // 1. Bybit
    while (bybit_q_.pop(e)) {
        if (e.symbol_idx >= states_.size()) continue;
        auto& s = states_[e.symbol_idx];
        if (e.kind == 0) apply_book(s, e, now, 1);
        else apply_trade(s, e, now, 1);
        add_touched(e.symbol_idx);
        popped++;
    }

    // 2. Bitunix
    while (bitunix_q_.pop(e)) {
        if (e.symbol_idx >= states_.size()) continue;
        auto& s = states_[e.symbol_idx];
        if (e.kind == 0) apply_book(s, e, now, 2);
        else apply_trade(s, e, now, 2);
        add_touched(e.symbol_idx);
        popped++;
    }

    // 3. OKX
    while (okx_q_.pop(e)) {
        if (e.symbol_idx >= states_.size()) continue;
        auto& s = states_[e.symbol_idx];
        if (e.kind == 0) apply_book(s, e, now, 3);
        else apply_trade(s, e, now, 3);
        add_touched(e.symbol_idx);
        popped++;
    }

    // 5. HTX
    while (htx_q_.pop(e)) {
        if (e.symbol_idx >= states_.size()) continue;
        auto& s = states_[e.symbol_idx];
        if (e.kind == 0) apply_book(s, e, now, 5);
        else apply_trade(s, e, now, 5);
        add_touched(e.symbol_idx);
        popped++;
    }

    // 4. Binance
    while (binance_q_.pop(e)) {
        if (e.symbol_idx >= states_.size()) continue;
        auto& s = states_[e.symbol_idx];
        if (e.kind == 0) apply_book(s, e, now, 0);
        else apply_trade(s, e, now, 0);
        add_touched(e.symbol_idx);
        popped++;
    }

    // 5. BingX
    while (bingx_q_.pop(e)) {
        if (e.symbol_idx >= states_.size()) continue;
        auto& s = states_[e.symbol_idx];
        if (e.kind == 0) apply_book(s, e, now, 4);
        else apply_trade(s, e, now, 4);
        add_touched(e.symbol_idx);
        popped++;
    }

    auto t_after_pop = std::chrono::steady_clock::now();
    auto pop_time_us = std::chrono::duration_cast<std::chrono::microseconds>(t_after_pop - t_start).count();

    // 5. Arb detection
    auto t_before_arb = std::chrono::steady_clock::now();

    if (arb_logger_) {
        for (uint32_t idx : touched) {
            check_arb_pairs(states_[idx], idx, now);
        }
    }

    auto t_after_arb = std::chrono::steady_clock::now();
    auto arb_time_us = std::chrono::duration_cast<std::chrono::microseconds>(t_after_arb - t_before_arb).count();

    // 6. Очистка
    for (auto idx : touched) {
        seen[idx] = 0;
    }

    auto t_end = std::chrono::steady_clock::now();
    auto total_us = std::chrono::duration_cast<std::chrono::microseconds>(t_end - t_start).count();

    // Логируем, если drain занял больше 1000 мкс
    if (total_us > 1000) {
        std::cout << "[PERF-DRAIN-DETAIL] engine=" << this
                  << " shard=" << shard_id
                  << " total=" << total_us << "us"
                  << " pop=" << pop_time_us << "us"
                  << " arb=" << arb_time_us << "us"
                  << " popped=" << popped
                  << " touched=" << touched.size() << "\n";
    }
}

// ── get_signal: no lock, consumer-only ──
CrossVenueSignalEngine::Signal
CrossVenueSignalEngine::get_signal(const std::string& symbol) const {
    Signal out;
    const auto& m = sym_to_idx_;
    auto it = m.find(symbol);
    if (it == m.end()) return out;
    const auto& s = states_[it->second];

    out.microprice_bybit    = s.microprice_bybit;
    out.microprice_bitunix  = s.microprice_bitunix;
    out.delta_baseline_bps  = s.delta_baseline;

    if (s.microprice_bitunix > 0.0 && s.microprice_bybit > 0.0) {
        double mid = (s.microprice_bybit + s.microprice_bitunix) / 2.0;
        if (mid > 0.0)
            out.delta_bps = (s.microprice_bybit - s.microprice_bitunix)
                            / mid * 10000.0;
    }

    if (!s.ofi_buf.empty()) {
        double sum = 0.0;
        for (double v : s.ofi_buf) sum += v;
        out.ofi_bybit = std::clamp(sum, -cfg_.ofi_clamp, cfg_.ofi_clamp);   // ← clamp
    }

    out.ret_500ms_bybit = std::clamp(compute_ret_500ms(s, s.last_mid_bybit),
                                     -cfg_.ret_clamp, cfg_.ret_clamp);

    out.bybit_flow_imbalance   = s.bybit_flow.imbalance();
    out.bitunix_flow_imbalance = s.bitunix_flow.imbalance();
    out.bybit_flow_count       = s.bybit_flow.trades.size();      // ← NEW
    out.bitunix_flow_count     = s.bitunix_flow.trades.size();

    double flow_component = 0.0;
    if (std::abs(out.bybit_flow_imbalance) > cfg_.flow_min_abs)
        flow_component = out.bybit_flow_imbalance * cfg_.bybit_flow_weight;

    out.flow_component_bps = flow_component;

    double delta_excess = out.delta_bps - out.delta_baseline_bps;

    double raw_skew = out.ofi_bybit * cfg_.ofi_weight
                      + out.ret_500ms_bybit * cfg_.return_weight
                      + flow_component;

    out.target_skew_bps = std::clamp(raw_skew, -cfg_.max_skew_bps, cfg_.max_skew_bps);
    out.cross_skew_bps  = out.target_skew_bps;
    return out;
}

void CrossVenueSignalEngine::log_arb(
        uint32_t sym_idx, const std::string& symbol, int direction,
        const char* leader_venue, double leader_bid, double leader_ask,
        uint64_t leader_ts_local_ms,
        const char* follower_venue, double follower_bid, double follower_ask,
        uint64_t follower_ts_local_ms,
        double spread_bps, uint64_t now,
        uint32_t pair_key, bool suspicious) {

    if (!arb_logger_) return;
    if (sym_idx >= states_.size()) return;

    const double net_edge = spread_bps - cfg_.arb_round_trip_fee_bps;
    if (net_edge < cfg_.arb_min_net_edge_bps) return;

    auto& track = states_[sym_idx].arb_tracks[pair_key];

    // ─── Raw duration (как раньше, для обратной совместимости) ───
    if (track.last_seen_ms > 0 && now > track.last_seen_ms &&
        now - track.last_seen_ms > 500) {
        track.first_seen_ms = now;
    }
    if (track.first_seen_ms == 0) track.first_seen_ms = now;
    track.last_seen_ms = now;
    const uint64_t duration_ms = now - track.first_seen_ms;

    // ─── NEW: fresh_duration — сколько времени обе стороны непрерывно свежие ───
    constexpr uint64_t kFreshThresholdMs = 50;   // одна сторона считается «свежей», если возраст ≤ 50 мс

    const uint64_t leader_age_ms   = now > leader_ts_local_ms
                                     ? now - leader_ts_local_ms : 0;
    const uint64_t follower_age_ms = now > follower_ts_local_ms
                                     ? now - follower_ts_local_ms : 0;
    const uint64_t threshold = (strcmp(leader_venue, "bingx") == 0 ||
                                strcmp(follower_venue, "bingx") == 0) ? 250 : 50;
    const bool both_fresh = (leader_age_ms   <= threshold)
                            && (follower_age_ms <= threshold);

    uint64_t fresh_duration_ms = 0;
    if (both_fresh) {
        // Ресет, только если был заметный gap (> 500 мс) между свежими наблюдениями
        if (track.last_fresh_ms == 0 ||
            (now > track.last_fresh_ms && now - track.last_fresh_ms > 500)) {
            track.fresh_first_seen_ms = now;
        }
        track.last_fresh_ms = now;
        fresh_duration_ms = now - track.fresh_first_seen_ms;
    } else {
        // Одна из сторон устарела — сбрасываем счётчик
        track.fresh_first_seen_ms = 0;
        track.last_fresh_ms = 0;
    }

    const bool is_persistent = (duration_ms > 10'000);
    const int64_t lag_ms = (int64_t)follower_ts_local_ms - (int64_t)leader_ts_local_ms;

    ArbLogger::Opportunity opp;
    opp.symbol               = symbol;
    opp.direction            = direction;
    opp.leader_venue         = leader_venue;
    opp.follower_venue       = follower_venue;
    opp.leader_bid           = leader_bid;
    opp.leader_ask           = leader_ask;
    opp.follower_bid         = follower_bid;
    opp.follower_ask         = follower_ask;
    opp.spread_bps           = spread_bps;
    opp.fee_bps              = cfg_.arb_round_trip_fee_bps;
    opp.net_edge_bps         = net_edge;
    opp.detected_ms          = now;
    opp.duration_ms          = duration_ms;
    opp.fresh_duration_ms    = fresh_duration_ms;   // ← NEW
    opp.leader_age_ms        = leader_age_ms;       // ← NEW
    opp.follower_age_ms      = follower_age_ms;     // ← NEW
    opp.lag_ms               = lag_ms;              // ← NEW
    opp.is_persistent        = is_persistent;
    opp.suspicious           = suspicious;
    opp.leader_ts_local_ms   = leader_ts_local_ms;
    opp.follower_ts_local_ms = follower_ts_local_ms;

    arb_logger_->record(opp);
}

void CrossVenueSignalEngine::check_arb_pairs(
        SymbolState& s, uint32_t sym_idx, uint64_t now) {
    static std::atomic<uint64_t> checks{0};
    static std::atomic<uint64_t> last_log_ms{0};

    checks.fetch_add(1, std::memory_order_relaxed);

    uint64_t last = last_log_ms.load(std::memory_order_relaxed);
    if (now - last >= 5000 &&
        last_log_ms.compare_exchange_strong(last, now)) {
        uint64_t c = checks.exchange(0);
        std::cout << "[PERF-ARB-CHECK] " << (c / 5.0)
                  << " checks/sec\n";
    }
    if (sym_idx >= idx_to_sym_.size()) return;
    const std::string& symbol = idx_to_sym_[sym_idx];

    auto venue_id = [](const char* v) -> uint32_t {
        if (strcmp(v, "binance") == 0) return 0;
        if (strcmp(v, "bybit")   == 0) return 1;
        if (strcmp(v, "bitunix") == 0) return 2;
        if (strcmp(v, "okx")     == 0) return 3;
        return 4;
    };

    auto check_pair = [&](const char* leader_name,
                          double lb, double la, uint64_t lt,
                          double lb_sz, double la_sz,
                          const char* follower_name,
                          double fb, double fa, uint64_t ft,
                          double fb_sz, double fa_sz) {

        // 1. Проверка на нулевые цены
        if (lb <= 0 || la <= 0 || fb <= 0 || fa <= 0) {
            return;
        }

        // 2. Проверка на нулевые таймстампы
        if (lt == 0 || ft == 0) {
            return;
        }

// 3. Проверка на устаревшие данные (STALE) — порог зависит от биржи
        const uint64_t leader_age_limit   = venue_max_age_ms(leader_name);
        const uint64_t follower_age_limit = venue_max_age_ms(follower_name);

        if (now > lt + leader_age_limit || now > ft + follower_age_limit) {
            return;
        }

        // 4. Проверка на инвертированный стакан (баг биржи)
        if (fb >= fa || lb >= la) {
            return;
        }

        const double mid_l = (lb + la) / 2.0;
        const double mid_f = (fb + fa) / 2.0;
        bool suspicious = false;
        if (mid_l > 0 && mid_f > 0) {
            // ═══ Жёсткий sanity: > 80 bps (0.8%) — точно broken/withdrawal-suspended
            const double mid_diff_pct = std::abs(mid_l - mid_f) / mid_l;
            if (mid_diff_pct > 0.008) {   // 80 bps — skip полностью
                return;
            }
//            suspicious = (mid_diff_pct > 0.005);   // 50 bps — пометить как suspicious
        }

        constexpr double kMinSizeUsd = 100.0;
        auto size_ok = [](double px, double sz) {
            return px > 0 && sz > 0 && px * sz >= kMinSizeUsd;
        };

        const uint32_t lid = venue_id(leader_name);
        const uint32_t fid = venue_id(follower_name);
        uint64_t trigger_ts = std::max(lt, ft);
        uint64_t detection_lag = now >= trigger_ts ? now - trigger_ts : 0;
        auto make_pair_key = [](uint32_t lid, uint32_t fid, uint32_t dir_bit) -> uint32_t {
            return ((lid * SymbolState::kMaxVenues + fid) * 2u) + dir_bit;
        };

        // Direction +1
        if (size_ok(fa, fa_sz) && size_ok(lb, lb_sz)) {
            const double spread = (lb - fa) / fa * 10000.0;

            static std::atomic<int> dbg_spread{0};
            if (dbg_spread.fetch_add(1) < 20) {
                std::cout << "[DEBUG-SPREAD] " << symbol << " " << leader_name << "->" << follower_name
                          << " | lb=" << lb << " fa=" << fa << " | spread_bps=" << std::fixed << std::setprecision(2) << spread << "\n";
            }

            const uint32_t pair_key = make_pair_key(lid, fid, 1u);
            log_arb(sym_idx, symbol, +1,
                    leader_name, lb, la, lt,           // ← lt
                    follower_name, fb, fa, ft,         // ← ft
                    spread, now, pair_key, suspicious);
        }
        // Direction -1
        if (size_ok(fb, fb_sz) && size_ok(la, la_sz)) {
            const double spread = (fb - la) / la * 10000.0;
            static std::atomic<int> dbg_spread2{0};
            if (dbg_spread2.fetch_add(1) < 20) {
                std::cout << "[DEBUG-SPREAD] " << symbol << " " << follower_name << "->" << leader_name
                          << " | fb=" << fb << " la=" << la << " | spread_bps=" << std::fixed << std::setprecision(2) << spread << "\n";
            }

            const uint32_t pair_key = make_pair_key(lid, fid, 0u);
            log_arb(sym_idx, symbol, -1,
                    leader_name, lb, la, lt,           // ← lt
                    follower_name, fb, fa, ft,         // ← ft
                    spread, now, pair_key, suspicious);
        }
    };

    // ═══════════════════════════════════════════════════════════
    // check_pair_both — проверяет оба направления
    // Если лидер меняется динамически — оба варианта покрываются
    // ═══════════════════════════════════════════════════════════

    // EXECUTABLE PAIRS ONLY (Binance — oracle, не торгуем)
    check_pair("bybit",   s.bybit_bid,   s.bybit_ask,   s.bybit_ts_ms,
               s.bybit_bid_size, s.bybit_ask_size,
               "bitunix", s.bitunix_bid, s.bitunix_ask, s.bitunix_ts_ms,
               s.bitunix_bid_size, s.bitunix_ask_size);

    check_pair("bybit",   s.bybit_bid,   s.bybit_ask,   s.bybit_ts_ms,
               s.bybit_bid_size, s.bybit_ask_size,
               "okx",     s.okx_bid,     s.okx_ask,     s.okx_ts_ms,
               s.okx_bid_size, s.okx_ask_size);

    check_pair("bitunix", s.bitunix_bid, s.bitunix_ask, s.bitunix_ts_ms,
               s.bitunix_bid_size, s.bitunix_ask_size,
               "okx",     s.okx_bid,     s.okx_ask,     s.okx_ts_ms,
               s.okx_bid_size, s.okx_ask_size);

    // BingX ↔ Bybit
    check_pair("bybit", s.bybit_bid, s.bybit_ask, s.bybit_ts_ms,
               s.bybit_bid_size, s.bybit_ask_size,
               "bingx", s.bingx_bid, s.bingx_ask, s.bingx_ts_ms,
               s.bingx_bid_size, s.bingx_ask_size);

// BingX ↔ OKX
    check_pair("okx", s.okx_bid, s.okx_ask, s.okx_ts_ms,
               s.okx_bid_size, s.okx_ask_size,
               "bingx", s.bingx_bid, s.bingx_ask, s.bingx_ts_ms,
               s.bingx_bid_size, s.bingx_ask_size);

// BingX ↔ Bitunix (если Bitunix включён)
    check_pair("bitunix", s.bitunix_bid, s.bitunix_ask, s.bitunix_ts_ms,
               s.bitunix_bid_size, s.bitunix_ask_size,
               "bingx", s.bingx_bid, s.bingx_ask, s.bingx_ts_ms,
               s.bingx_bid_size, s.bingx_ask_size);

    // HTX ↔ Bybit
    check_pair("bybit", s.bybit_bid, s.bybit_ask, s.bybit_ts_ms,
               s.bybit_bid_size, s.bybit_ask_size,
               "htx", s.htx_bid, s.htx_ask, s.htx_ts_ms,
               s.htx_bid_size, s.htx_ask_size);

// HTX ↔ OKX
    check_pair("okx", s.okx_bid, s.okx_ask, s.okx_ts_ms,
               s.okx_bid_size, s.okx_ask_size,
               "htx", s.htx_bid, s.htx_ask, s.htx_ts_ms,
               s.htx_bid_size, s.htx_ask_size);

// HTX ↔ BingX
    check_pair("bingx", s.bingx_bid, s.bingx_ask, s.bingx_ts_ms,
               s.bingx_bid_size, s.bingx_ask_size,
               "htx", s.htx_bid, s.htx_ask, s.htx_ts_ms,
               s.htx_bid_size, s.htx_ask_size);

    // ═══ Лаг между биржами (раз в 5000 вызовов) ═══
    static std::atomic<uint64_t> _dbg_count{0};
    if (++_dbg_count % 5000 == 0) {
        int64_t lag_bybit_bitunix   = (int64_t)s.bybit_ts_ms   - (int64_t)s.bitunix_ts_ms;
        int64_t lag_bybit_okx       = (int64_t)s.bybit_ts_ms   - (int64_t)s.okx_ts_ms;
        int64_t lag_bitunix_okx     = (int64_t)s.bitunix_ts_ms - (int64_t)s.okx_ts_ms;
        std::cout << "[ARB-CHECK] " << symbol
                  << " lag_bybit_bitunix=" << lag_bybit_bitunix << "ms"
                  << " lag_bybit_okx="     << lag_bybit_okx     << "ms"
                  << " lag_bitunix_okx="   << lag_bitunix_okx   << "ms"
                  << " | age: bybit=" << (now - s.bybit_ts_ms)
                  << " bitunix=" << (now - s.bitunix_ts_ms)
                  << " okx=" << (now - s.okx_ts_ms) << "\n";
    }
}

std::pair<double, bool> CrossVenueSignalEngine::get_current_spread(
        const std::string& symbol, int direction) const {
    const auto& m = sym_to_idx_;
    auto it = m.find(symbol);
    if (it == m.end()) return {0.0, false};

    const auto& s = states_[it->second];

    // Bybit + Binance — единственная пара с которой работает paper executor
    double lb = s.binance_bid, la = s.binance_ask;
    double fb = s.bybit_bid,   fa = s.bybit_ask;
    uint64_t lt = s.binance_ts_ms, ft = s.bybit_ts_ms;
    uint64_t now = now_ms();

    if (lb <= 0 || la <= 0 || fb <= 0 || fa <= 0) return {0.0, false};
    // Sanity: crossed book
    if (lb >= la || fb >= fa) return {0.0, false};
    // Stale: > 500ms — data уже мертва
    if (now > lt + 500 || now > ft + 500) return {0.0, false};

    double spread;
    if (direction > 0) {
        // buy follower (bybit) ask, sell leader (binance) bid
        spread = (lb - fa) / fa * 10000.0;
    } else {
        // sell follower (bybit) bid, buy leader (binance) ask
        spread = (fb - la) / la * 10000.0;
    }
    return {spread, true};
}

CrossVenueSignalEngine::SpreadCheck
CrossVenueSignalEngine::get_spread_with_freshness(
        const std::string& symbol, int direction,
        uint64_t exec_at_ms,
        uint64_t leader_max_age_ms, uint64_t follower_max_age_ms,
        const std::string& leader_venue,
        const std::string& follower_venue) const {
    SpreadCheck out;
    const auto& m = sym_to_idx_;
    auto it = m.find(symbol);
    if (it == m.end()) return out;

    const auto& s = states_[it->second];

    // ═══ Выбрать samples по venue ═══
    const std::deque<SymbolState::BidAskSample>* leader_samples = nullptr;
    const std::deque<SymbolState::BidAskSample>* follower_samples = nullptr;
    double follower_bid_sz = 0.0, follower_ask_sz = 0.0;

    if      (leader_venue == "binance") leader_samples = &s.binance_samples;
    else if (leader_venue == "bybit")   leader_samples = &s.bybit_samples;
    else if (leader_venue == "bitunix") leader_samples = &s.bitunix_samples;
    else if (leader_venue == "okx")     leader_samples = &s.okx_samples;
    else if (leader_venue == "bingx") leader_samples = &s.bingx_samples;

    if      (follower_venue == "binance") { follower_samples = &s.binance_samples; follower_bid_sz = s.binance_bid_size; follower_ask_sz = s.binance_ask_size; }
    else if (follower_venue == "bybit")   { follower_samples = &s.bybit_samples;   follower_bid_sz = s.bybit_bid_size;   follower_ask_sz = s.bybit_ask_size;   }
    else if (follower_venue == "bitunix") { follower_samples = &s.bitunix_samples; follower_bid_sz = s.bitunix_bid_size; follower_ask_sz = s.bitunix_ask_size; }
    else if (follower_venue == "okx")     { follower_samples = &s.okx_samples;     follower_bid_sz = s.okx_bid_size;     follower_ask_sz = s.okx_ask_size;     }
    else if (follower_venue == "bingx") { follower_samples = &s.bingx_samples; follower_bid_sz = s.bingx_bid_size; follower_ask_sz = s.bingx_ask_size; }
    else if (follower_venue == "htx") {
        follower_samples = &s.htx_samples;
        follower_bid_sz = s.htx_bid_size;
        follower_ask_sz = s.htx_ask_size;
    }

    if (!leader_samples || !follower_samples) return out;

    const SymbolState::BidAskSample* leader_s   = nullptr;
    const SymbolState::BidAskSample* follower_s = nullptr;

    // Ищем последний сэмпл, который был ДО или В момент exec_at_ms
    for (const auto& sample : *leader_samples) {
        if (sample.ts_ms <= exec_at_ms) leader_s = &sample;
        else break;
    }
    for (const auto& sample : *follower_samples) {
        if (sample.ts_ms <= exec_at_ms) follower_s = &sample;
        else break;
    }

    if (!leader_s || !follower_s) {
        return out; // Не нашли данных на момент исполнения
    }

    // ═══ УНИВЕРСАЛЬНЫЙ РАСЧЁТ ВОЗРАСТА ДАННЫХ ═══
    uint64_t leader_age = exec_at_ms - leader_s->ts_ms;
    uint64_t follower_age = exec_at_ms - follower_s->ts_ms;

    // Сохраняем в структуру для логирования на стороне вызывающего
    out.leader_ts_ms = leader_s->ts_ms;
    out.follower_ts_ms = follower_s->ts_ms;
    out.leader_age_ms = leader_age;
    out.follower_age_ms = follower_age;

    if (leader_age > leader_max_age_ms || follower_age > follower_max_age_ms) {
        return out;
    }

    // Проверка на инвертированный стакан (защита от плохих данных)
    if (follower_s->bid >= follower_s->ask) return out;
    if (leader_s->bid >= leader_s->ask) return out;

    double lb = leader_s->bid, la = leader_s->ask;
    double fb = follower_s->bid, fa = follower_s->ask;

    if (direction > 0) {
        out.spread_bps = (lb - fa) / fa * 10000.0;
    } else {
        out.spread_bps = (fb - la) / la * 10000.0;
    }

    out.mid_price = (fb + fa) / 2.0;
    out.bid_size  = follower_bid_sz;
    out.ask_size  = follower_ask_sz;

    out.valid = true;
    return out;
}

std::pair<double,double> CrossVenueSignalEngine::get_venue_bbo(
        const std::string& symbol, const char* venue) const {
    const auto& m = sym_to_idx_;
    auto it = m.find(symbol);
    if (it == m.end()) return {0.0, 0.0};

    const auto& s = states_[it->second];
    if (strcmp(venue, "bybit")   == 0) return {s.bybit_bid,   s.bybit_ask};
    if (strcmp(venue, "binance") == 0) return {s.binance_bid, s.binance_ask};
    if (strcmp(venue, "bitunix") == 0) return {s.bitunix_bid, s.bitunix_ask};
    if (strcmp(venue, "okx")     == 0) return {s.okx_bid,     s.okx_ask};
    if (strcmp(venue, "bingx") == 0) return {s.bingx_bid, s.bingx_ask};
    if (strcmp(venue, "htx") == 0) return {s.htx_bid, s.htx_ask};
    return {0.0, 0.0};
}

CrossVenueSignalEngine::VenueBBOFull
CrossVenueSignalEngine::get_venue_bbo_full(
        const std::string& symbol, const char* venue) const {
    VenueBBOFull out;
    auto it = sym_to_idx_.find(symbol);
    if (it == sym_to_idx_.end()) return out;
    const auto& s = states_[it->second];

    if      (strcmp(venue, "bybit")   == 0) {
        out.bid = s.bybit_bid;   out.ask = s.bybit_ask;
        out.bid_size = s.bybit_bid_size; out.ask_size = s.bybit_ask_size;
        out.ts_ms = s.bybit_ts_ms;
    } else if (strcmp(venue, "binance") == 0) {
        out.bid = s.binance_bid; out.ask = s.binance_ask;
        out.bid_size = s.binance_bid_size; out.ask_size = s.binance_ask_size;
        out.ts_ms = s.binance_ts_ms;
    } else if (strcmp(venue, "bitunix") == 0) {
        out.bid = s.bitunix_bid; out.ask = s.bitunix_ask;
        out.bid_size = s.bitunix_bid_size; out.ask_size = s.bitunix_ask_size;
        out.ts_ms = s.bitunix_ts_ms;
    } else if (strcmp(venue, "okx")     == 0) {
        out.bid = s.okx_bid;     out.ask = s.okx_ask;
        out.bid_size = s.okx_bid_size; out.ask_size = s.okx_ask_size;
        out.ts_ms = s.okx_ts_ms;
    } else if (strcmp(venue, "bingx")   == 0) {
        out.bid = s.bingx_bid;   out.ask = s.bingx_ask;
        out.bid_size = s.bingx_bid_size; out.ask_size = s.bingx_ask_size;
        out.ts_ms = s.bingx_ts_ms;
    } else if (strcmp(venue, "htx")     == 0) {
        out.bid = s.htx_bid;     out.ask = s.htx_ask;
        out.bid_size = s.htx_bid_size; out.ask_size = s.htx_ask_size;
        out.ts_ms = s.htx_ts_ms;
    }
    return out;
}

// ============================================================
// Binance OFI (Cont-Kukanov-Stoikov) — независимый state
// ============================================================
double CrossVenueSignalEngine::compute_binance_ofi(
        SymbolState& s, double bid, double ask,
        double bid_size, double ask_size) {
    double ofi = 0.0;
    if (s.binance_last_bid > 0.0) {
        // Bid side
        if (bid >= s.binance_last_bid) {
            ofi += (bid_size - s.binance_last_bid_sz);
        } else {
            ofi -= s.binance_last_bid_sz;
        }
        // Ask side
        if (ask <= s.binance_last_ask) {
            ofi -= (ask_size - s.binance_last_ask_sz);
        } else {
            ofi += s.binance_last_ask_sz;
        }
    }
    s.binance_last_bid = bid;
    s.binance_last_ask = ask;
    s.binance_last_bid_sz = bid_size;
    s.binance_last_ask_sz = ask_size;

    // Normalize
    double norm = std::max(1.0, (bid_size + ask_size) / 2.0);
    ofi /= norm;
    s.binance_ofi_buf.push_back(ofi);
    while (s.binance_ofi_buf.size() > cfg_.ofi_window) s.binance_ofi_buf.pop_front();
    return ofi;
}

// ============================================================
// Lead-lag bucket processor — CUSUM + composite signal
// ============================================================
void CrossVenueSignalEngine::process_lead_lag_bucket_for_venue(
        SymbolState& s, uint32_t sym_idx, uint64_t now_ms, int venue_id) {

    if (sym_idx >= idx_to_sym_.size()) return;
    if (venue_id < 0 || venue_id >= s.venues.size()) return;

    auto& v = s.venues[venue_id];

    // Cooldown
    if (now_ms - v.cusum.last_fire_ms < cfg_.ll_cooldown_ms) {
        v.trade_signal.aggressive_buy_usd = 0.0;
        v.trade_signal.aggressive_sell_usd = 0.0;
        v.depth_stats.ask_depth_decrease_usd = 0.0;
        v.depth_stats.bid_depth_decrease_usd = 0.0;
        return;
    }

    // 1. Trade-based signal
    double net_aggressive_usd = v.trade_signal.aggressive_buy_usd - v.trade_signal.aggressive_sell_usd;
    double mid_price = (v.bid + v.ask) / 2.0;
    double trade_signal_bps = (net_aggressive_usd / mid_price) * 10000.0;

    // 2. Depth-based signal
    double net_depth_change_usd = v.depth_stats.ask_depth_decrease_usd - v.depth_stats.bid_depth_decrease_usd;
    double current_depth_usd = (v.bid * v.bid_size + v.ask * v.ask_size);
    double depth_signal_bps = (net_depth_change_usd / std::max(current_depth_usd, 1.0)) * 10000.0;
    depth_signal_bps = std::clamp(depth_signal_bps, -500.0, 500.0);

    // 3. Комбинируем (60% trades + 40% depth)
    double combined_signal_bps = 0.6 * trade_signal_bps + 0.4 * depth_signal_bps;

    // Reset сигналов после чтения
    v.trade_signal.aggressive_buy_usd = 0.0;
    v.trade_signal.aggressive_sell_usd = 0.0;
    v.depth_stats.ask_depth_decrease_usd = 0.0;
    v.depth_stats.bid_depth_decrease_usd = 0.0;

    // 4. Threshold
    double min_move_ptr = cfg_.ll_min_final_move_bps;
    if (std::abs(combined_signal_bps) < min_move_ptr) return;

    // 5. Direction & 6. Cumulative move & 7. Sanity check
    bool fire_up   = combined_signal_bps > 0;
    bool fire_down = combined_signal_bps < 0;

    double cum_move_bps = 0.0;
    if (v.mid_history.size() >= 2) {
        const double oldest = v.mid_history.front().second;
        if (oldest > 0) cum_move_bps = (v.microprice - oldest) / oldest * 10000.0;
    }

    if (fire_up   && cum_move_bps < -2.0) return;
    if (fire_down && cum_move_bps >  2.0) return;

    // ═══ 8. FIRE: Проверяем, имеет ли эта биржа право быть Oracle ═══
    if (!is_valid_oracle(venue_id)) {
        return; // Биржа (например, BingX) показала движение, но мы не считаем её лидером
    }

    const std::string& symbol = idx_to_sym_[sym_idx];
    v.cusum.last_fire_ms = now_ms;

    if (leader_move_cb_) {
        leader_move_cb_(symbol, venue_id, cum_move_bps, v.bid, v.ask, now_ms);
    }
// NEW: record move AFTER callback — чтобы callback видел состояние
// ДО текущего события. record_move добавит текущее событие в историю
// для будущих сигналов.
    this->record_move(sym_idx, venue_id, cum_move_bps, now_ms);
}

auto CrossVenueSignalEngine::get_follower_toxicity(
        const std::string& symbol, const char* follower_venue) const -> double {
    auto it = sym_to_idx_.find(symbol);
    if (it == sym_to_idx_.end()) return 0.0;
    const auto& s = states_[it->second];

    const TradeFlow* flow = nullptr;
    if      (strcmp(follower_venue, "bybit")   == 0) flow = &s.bybit_flow;
    else if (strcmp(follower_venue, "okx")     == 0) flow = &s.okx_flow;
    else if (strcmp(follower_venue, "bingx")   == 0) flow = &s.bingx_flow;
    else if (strcmp(follower_venue, "bitunix") == 0) flow = &s.bitunix_flow;
    else if (strcmp(follower_venue, "htx")     == 0) flow = &s.htx_flow;
    else return 0.0;

    double total = flow->buy_vol + flow->sell_vol;
    if (total < 1.0) return 0.0;
    return std::abs(flow->buy_vol - flow->sell_vol) / total;
}

auto CrossVenueSignalEngine::get_follower_ofi(
        const std::string& symbol, const char* follower_venue) const -> double {
    auto it = sym_to_idx_.find(symbol);
    if (it == sym_to_idx_.end()) return 0.0;
    const auto& s = states_[it->second];

    if      (strcmp(follower_venue, "bybit")   == 0) return s.bybit_flow.imbalance();
    else if (strcmp(follower_venue, "okx")     == 0) return s.okx_flow.imbalance();
    else if (strcmp(follower_venue, "bingx")   == 0) return s.bingx_flow.imbalance();
    else if (strcmp(follower_venue, "bitunix") == 0) return s.bitunix_flow.imbalance();
    else if (strcmp(follower_venue, "htx")     == 0) return s.htx_flow.imbalance();
    return 0.0;
}

auto CrossVenueSignalEngine::get_current_sigma_bps(const std::string& symbol) const -> double {
    auto it = sym_to_idx_.find(symbol);
    if (it == sym_to_idx_.end()) return 5.0; // fallback

    const auto& s = states_[it->second];

    // Приоритет: волатильность Binance (venue 0) как главного маркета
    if (s.venues.size() > 0 && s.venues[0].current_sigma_bps > 0.0) {
        return s.venues[0].current_sigma_bps;
    }

    // Фоллбек: если Binance нет, берем любую доступную из пула орклов
    if (s.venues.size() > 3 && s.venues[3].current_sigma_bps > 0.0) {
        return s.venues[3].current_sigma_bps; // OKX
    }

    return 5.0; // дефолтное значение, если данных нет
}

auto CrossVenueSignalEngine::get_avg_sigma_1m_bps(const std::string& symbol) const -> double {
    // Для простоты пока вернем текущую, в идеале здесь должно быть EMA от sigma
    return get_current_sigma_bps(symbol);
}

auto CrossVenueSignalEngine::queue_depth() const -> size_t {
    return bybit_q_.size_approx()
           + bitunix_q_.size_approx()
           + okx_q_.size_approx()
           + binance_q_.size_approx()
           + bingx_q_.size_approx()
           + htx_q_.size_approx();
}

void CrossVenueSignalEngine::on_bingx_book(
        const std::string& symbol, double bid, double ask,
        double bid_size, double ask_size, uint64_t ts_local_ms) {
    static std::atomic<uint64_t> eng_count{0};
    auto n = eng_count.fetch_add(1, std::memory_order_relaxed);
    if (n % 1000 == 0) {
        std::cerr << "[ENGINE-BINGX] received=" << n
                  << " this=" << this
                  << " sym=" << symbol
                  << " known=" << sym_to_idx_.size() << "\n";
    }

    auto it = sym_to_idx_.find(symbol);
    if (it == sym_to_idx_.end()) {
        static std::atomic<uint64_t> unknown{0};
        auto u = unknown.fetch_add(1, std::memory_order_relaxed);
        if ((u & 0xFF) == 0) {
            std::cerr << "[ENGINE-BINGX-UNKNOWN] total=" << u
                      << " sym='" << symbol << "'"
                      << " known=" << sym_to_idx_.size() << "\n";
        }
        return;
    }
    CvEvent e{};
    e.ts_ms = ts_local_ms;
    e.a = bid; e.b = ask; e.c = bid_size; e.d = ask_size;
    e.symbol_idx = it->second;
    e.kind = 0;
    if (!bingx_q_.push(e)) {
        auto n = total_drops_.fetch_add(1, std::memory_order_relaxed);
        if (n % 1000 == 0) {
            std::cerr << "[ENGINE-BINGX] received=" << n
                      << " this=" << this << " sym=" << symbol << "\n";
        }
        if ((n & 0xFF) == 0)
            std::cerr << "[CROSS] bingx queue full (drops=" << n
                      << " depth=" << bingx_q_.size_approx() << ")\n";
    }
}

void CrossVenueSignalEngine::on_bingx_trade(
        const std::string& symbol, double price, double size,
        bool is_buyer_maker) {
    auto it = sym_to_idx_.find(symbol);
    if (it == sym_to_idx_.end()) return;
    CvEvent e{};
    e.ts_ms = now_ms();
    e.a = price; e.b = size;
    e.symbol_idx = it->second;
    e.kind = 1;
    e.is_bm = is_buyer_maker ? 1 : 0;
    if (!bingx_q_.push(e)) {
        auto n = total_drops_.fetch_add(1, std::memory_order_relaxed);
        if ((n & 0xFF) == 0)
            std::cerr << "[CROSS] bingx trade queue full (drops=" << n << ")\n";
    }
}

void CrossVenueSignalEngine::on_htx_book(
        const std::string& symbol, double bid, double ask,
        double bid_size, double ask_size, uint64_t ts_local_ms) {
    auto it = sym_to_idx_.find(symbol);
    if (it == sym_to_idx_.end()) return;
    CvEvent e{};
    e.ts_ms = ts_local_ms;
    e.a = bid; e.b = ask; e.c = bid_size; e.d = ask_size;
    e.symbol_idx = it->second;
    e.kind = 0;
    if (!htx_q_.push(e)) {
        auto n = total_drops_.fetch_add(1, std::memory_order_relaxed);
        if ((n & 0xFF) == 0)
            std::cerr << "[CROSS] htx queue full (drops=" << n
                      << " depth=" << htx_q_.size_approx() << ")\n";
    }
}

void CrossVenueSignalEngine::on_htx_trade(
        const std::string& symbol, double price, double size,
        bool is_buyer_maker) {
    auto it = sym_to_idx_.find(symbol);
    if (it == sym_to_idx_.end()) return;
    CvEvent e{};
    e.ts_ms = now_ms();
    e.a = price; e.b = size;
    e.symbol_idx = it->second;
    e.kind = 1;
    e.is_bm = is_buyer_maker ? 1 : 0;
    if (!htx_q_.push(e)) {
        auto n = total_drops_.fetch_add(1, std::memory_order_relaxed);
        if ((n & 0xFF) == 0)
            std::cerr << "[CROSS] htx trade queue full (drops=" << n << ")\n";
    }
}

// ═══════════════════════════════════════════════════════════════
// Event-based leader detection
// ═══════════════════════════════════════════════════════════════

void CrossVenueSignalEngine::record_move(
        uint32_t symbol_idx, int venue_id, double move_bps, uint64_t ts_ms) {

    // Добавлена проверка на nullptr
    if (symbol_idx >= leader_stats_.size() || !leader_stats_[symbol_idx]) return;
    if (venue_id < 0 || venue_id >= 6) return;
    if (std::abs(move_bps) < cfg_.leader_min_move_bps) return;

    // ГЛАВНОЕ ИЗМЕНЕНИЕ: разыменовываем unique_ptr, чтобы получить ссылку на объект
    auto& ls = *leader_stats_[symbol_idx];
    std::lock_guard lk(ls.mtx);

    const uint64_t kWindow = cfg_.leader_event_window_ms;

    // Drop events older than 4× window
    while (!ls.recent_events.empty() &&
           (ts_ms - ls.recent_events.front().ts_ms) > kWindow * 4) {
        ls.recent_events.pop_front();
    }

    // Try to join existing event within window
    bool joined = false;
    if (!ls.recent_events.empty()) {
        auto& last = ls.recent_events.back();
        if ((ts_ms - last.ts_ms) < kWindow) {
            last.active_mask |= static_cast<uint8_t>(1u << venue_id);
            if (std::abs(move_bps) > std::abs(last.move_bps)) {
                last.move_bps = move_bps;
            }
            joined = true;
        }
    }

    if (!joined) {
        LeaderStats::EventRecord ev{};
        ev.ts_ms = ts_ms;
        ev.first_venue = venue_id;
        ev.move_bps = move_bps;
        ev.active_mask = static_cast<uint8_t>(1u << venue_id);
        ls.recent_events.push_back(ev);
        while (ls.recent_events.size() > cfg_.leader_event_history) {
            ls.recent_events.pop_front();
        }
    }

    // Recompute wins from rolling history
    ls.wins.fill(0);
    ls.participations.fill(0);
    for (const auto& ev : ls.recent_events) {
        if (ev.first_venue >= 0 && ev.first_venue < 6) {
            ls.wins[ev.first_venue]++;
        }
        for (int v = 0; v < 6; ++v) {
            if (ev.active_mask & (1u << v)) ls.participations[v]++;
        }
    }

    // Leader selection
    int best = -1;
    uint64_t best_wins = 0;
    for (int v = 0; v < 6; ++v) {
        if (ls.wins[v] > best_wins) {
            best_wins = ls.wins[v];
            best = v;
        }
    }

    const uint64_t total = ls.recent_events.size();
    if (best >= 0 && total >= cfg_.leader_min_events) {
        const double conf = static_cast<double>(best_wins) / total;
        if (conf >= cfg_.leader_min_confidence) {
            ls.leader_venue = best;
            ls.leader_confidence = conf;
        } else {
            ls.leader_venue = -1;
            ls.leader_confidence = conf;
        }
    } else {
        ls.leader_venue = -1;
        ls.leader_confidence = 0.0;
    }
    ls.last_compute_ms = ts_ms;
}

auto CrossVenueSignalEngine::get_leader(uint32_t symbol_idx) const -> std::pair<int, double> {
    if (symbol_idx >= leader_stats_.size() || !leader_stats_[symbol_idx]) {
        return {-1, 0.0};
    }

    const auto& ls = *leader_stats_[symbol_idx];
    std::lock_guard lk(ls.mtx);
    return {ls.leader_venue, ls.leader_confidence};
}

auto CrossVenueSignalEngine::get_leader_by_symbol(
        const std::string& symbol) const -> std::pair<int, double> {
    auto it = sym_to_idx_.find(symbol);
    if (it == sym_to_idx_.end()) return {-1, 0.0};
    return get_leader(it->second);
}

std::string CrossVenueSignalEngine::dump_leader_stats(uint32_t symbol_idx) const {
    if (symbol_idx >= leader_stats_.size() || !leader_stats_[symbol_idx]) {
        return "OOB";
    }

    const auto& ls = *leader_stats_[symbol_idx];
    std::lock_guard lk(ls.mtx);

    std::ostringstream oss;
    oss << "n=" << ls.recent_events.size()
        << " leader=" << ls.leader_venue
        << " conf=" << std::fixed << std::setprecision(2) << ls.leader_confidence
        << " wins=[";
    for (int v = 0; v < 6; ++v) {
        if (v > 0) oss << ",";
        oss << ls.wins[v];
    }
    oss << "]";
    return oss.str();
}

auto CrossVenueSignalEngine::get_toxic_features(
        const std::string& symbol, const char* venue) const -> CrossVenueSignalEngine::VenueToxicFeatures {
    VenueToxicFeatures out;
    auto it = sym_to_idx_.find(symbol);
    if (it == sym_to_idx_.end()) {
        return out;
    }
    int vid = venue_name_to_id(venue);
    if (vid < 0 || vid >= 6) {
        return out;
    }
    const auto& s = states_[it->second];
    out.mh_ofi = s.mh_ofi[vid];
    out.bid_depth_decay_per_sec = s.depth_decay[vid].bid_decay_usd_per_sec();
    out.ask_depth_decay_per_sec = s.depth_decay[vid].ask_decay_usd_per_sec();
    return out;
}

double CrossVenueSignalEngine::get_trade_flow_imbalance(
        const std::string& symbol, const char* venue) const {
    auto it = sym_to_idx_.find(symbol);
    if (it == sym_to_idx_.end()) return 0.0;
    int vid = venue_name_to_id(venue);
    if (vid < 0 || vid >= 6) return 0.0;
    const auto& s = states_[it->second];

    // Используем существующие TradeFlow объекты (buy_vol/sell_vol накоплены в apply_trade)
    const TradeFlow* flow = nullptr;
    switch (vid) {
        case 0: flow = &s.binance_flow; break;
        case 1: flow = &s.bybit_flow;   break;
        case 2: flow = &s.bitunix_flow; break;
        case 3: flow = &s.okx_flow;     break;
        case 4: flow = &s.bingx_flow;   break;
        case 5: flow = &s.htx_flow;     break;
        default: return 0.0;
    }
    const double buy_v = flow->buy_vol;
    const double sell_v = flow->sell_vol;
    const double total = buy_v + sell_v;
    if (total < 1e-9) return 0.0;
    return (buy_v - sell_v) / total;
}