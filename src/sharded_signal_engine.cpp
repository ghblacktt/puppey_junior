#include "sharded_signal_engine.h"
#include <functional>
#include <iostream>

ShardedSignalEngine::ShardedSignalEngine(const Config& cfg)
        : map_mutex_() { // <-- ЯВНАЯ ИНИЦИАЛИЗАЦИЯ
    shards_.reserve(cfg.num_shards);
    for (size_t i = 0; i < cfg.num_shards; ++i) {
        shards_.push_back(std::make_unique<CrossVenueSignalEngine>(cfg.engine_cfg));
    }
    std::cout << "[ShardedEngine] Created with " << cfg.num_shards << " shards\n";
}

size_t ShardedSignalEngine::get_shard_id(const std::string& symbol) const {
    std::lock_guard<std::recursive_mutex> lock(map_mutex_);
    auto it = symbol_to_shard_.find(symbol);
    if (it != symbol_to_shard_.end()) return it->second;
    return std::hash<std::string>{}(symbol) % shards_.size();
}

CrossVenueSignalEngine* ShardedSignalEngine::get_shard(size_t shard_id) {
    return shards_[shard_id].get();
}

void ShardedSignalEngine::set_arb_logger(ArbLogger* logger) {
    arb_logger_ = logger;
    for (auto& shard : shards_) {
        shard->set_arb_logger(logger);
    }
}

void ShardedSignalEngine::set_leader_move_callback(
        std::function<void(const std::string&, int, double, double, double, uint64_t)> cb) {
    for (auto& shard : shards_) {
        shard->set_leader_move_callback(cb);
    }
}

// Маршрутизация событий
void ShardedSignalEngine::on_bybit_book(const std::string& symbol, double bid, double ask,
                                        double bid_size, double ask_size, uint64_t ts_local_ms) {
    size_t shard_id = get_shard_id(symbol);
    shards_[shard_id]->on_bybit_book(symbol, bid, ask, bid_size, ask_size, ts_local_ms);
}

void ShardedSignalEngine::on_okx_book(const std::string& symbol, double bid, double ask,
                                      double bid_size, double ask_size, uint64_t ts_local_ms) {
    size_t shard_id = get_shard_id(symbol);
    shards_[shard_id]->on_okx_book(symbol, bid, ask, bid_size, ask_size, ts_local_ms);
}

void ShardedSignalEngine::on_binance_book(const std::string& symbol, double bid, double ask,
                                          double bid_size, double ask_size, uint64_t ts_local_ms) {
    size_t shard_id = get_shard_id(symbol);
    shards_[shard_id]->on_binance_book(symbol, bid, ask, bid_size, ask_size, ts_local_ms);
}

void ShardedSignalEngine::on_bitunix_book(const std::string& symbol, double bid, double ask,
                                          double bid_size, double ask_size, uint64_t ts_local_ms) {
    size_t shard_id = get_shard_id(symbol);
    shards_[shard_id]->on_bitunix_book(symbol, bid, ask, bid_size, ask_size, ts_local_ms);
}

void ShardedSignalEngine::set_symbols(const std::vector<std::string>& syms) {
    std::lock_guard<std::recursive_mutex> lock(map_mutex_);
    std::cout << "[ShardedEngine] set_symbols called with " << syms.size() << " symbols\n";

    symbol_to_shard_.clear();

    std::vector<std::vector<std::string>> shard_symbols(shards_.size());
    for (const auto& s : syms) {
        size_t sid = std::hash<std::string>{}(s) % shards_.size();
        symbol_to_shard_[s] = sid;
        shard_symbols[sid].push_back(s);
    }

    for (size_t i = 0; i < shards_.size(); ++i) {
        shards_[i]->set_symbols(shard_symbols[i]);
        std::cout << "[ShardedEngine] Shard " << i << ": " << shard_symbols[i].size() << " symbols\n";
    }

    std::cout << "[ShardedEngine] symbol_to_shard_ size: " << symbol_to_shard_.size() << "\n";
}

CrossVenueSignalEngine* ShardedSignalEngine::get_shard_for_symbol(const std::string& symbol) {
    std::lock_guard<std::recursive_mutex> lock(map_mutex_);
    auto it = symbol_to_shard_.find(symbol);
    if (it != symbol_to_shard_.end()) {
        return shards_[it->second].get();
    }
    return shards_[0].get(); // Fallback
}

void ShardedSignalEngine::drain_all(uint64_t now_ms) {
    for (size_t i = 0; i < shards_.size(); ++i) {
        shards_[i]->drain(now_ms, i);
    }
}

std::pair<double, double> ShardedSignalEngine::get_venue_bbo(const std::string& symbol, const char* venue) const {
//    std::cerr << "[DEBUG] get_venue_bbo called. this=" << this << " symbol=" << symbol << "\n";

    std::lock_guard<std::recursive_mutex> lock(map_mutex_);

    // Защита от неинициализированного map
    if (symbol_to_shard_.empty()) {
        std::cerr << "[ShardedEngine] CRITICAL: symbol_to_shard_ is EMPTY! Symbol: " << symbol << "\n";
        return {0.0, 0.0};
    }

    auto it = symbol_to_shard_.find(symbol);
    if (it == symbol_to_shard_.end()) {
        std::cerr << "[ShardedEngine] Symbol not found in map: " << symbol << "\n";
        return {0.0, 0.0};
    }

    if (it->second >= shards_.size()) {
        std::cerr << "[ShardedEngine] Invalid shard ID: " << it->second << " for symbol: " << symbol << "\n";
        return {0.0, 0.0};
    }

    if (!shards_[it->second]) {
        std::cerr << "[ShardedEngine] Shard " << it->second << " is NULL!\n";
        return {0.0, 0.0};
    }

    return shards_[it->second]->get_venue_bbo(symbol, venue);
}

CrossVenueSignalEngine::VenueBBOFull
ShardedSignalEngine::get_venue_bbo_full(
        const std::string& symbol, const char* venue) const {
    std::lock_guard<std::recursive_mutex> lock(map_mutex_);
    if (symbol_to_shard_.empty()) return {};
    auto it = symbol_to_shard_.find(symbol);
    if (it == symbol_to_shard_.end() || it->second >= shards_.size() || !shards_[it->second])
        return {};
    return shards_[it->second]->get_venue_bbo_full(symbol, venue);
}

double ShardedSignalEngine::get_current_sigma_bps(const std::string& symbol) const {
    std::lock_guard<std::recursive_mutex> lock(map_mutex_);
    if (symbol_to_shard_.empty()) return 5.0;

    auto it = symbol_to_shard_.find(symbol);
    if (it == symbol_to_shard_.end() || it->second >= shards_.size() || !shards_[it->second]) {
        return 5.0;
    }

    return shards_[it->second]->get_current_sigma_bps(symbol);
}

double ShardedSignalEngine::get_follower_toxicity(
        const std::string& symbol, const char* follower_venue) const {
    std::lock_guard<std::recursive_mutex> lock(map_mutex_);
    if (symbol_to_shard_.empty()) return 0.0;

    auto it = symbol_to_shard_.find(symbol);
    if (it == symbol_to_shard_.end() || it->second >= shards_.size() || !shards_[it->second]) {
        return 0.0;
    }

    return shards_[it->second]->get_follower_toxicity(symbol, follower_venue);
}

double ShardedSignalEngine::get_follower_ofi(
        const std::string& symbol, const char* follower_venue) const {
    std::lock_guard<std::recursive_mutex> lock(map_mutex_);
    if (symbol_to_shard_.empty()) return 0.0;

    auto it = symbol_to_shard_.find(symbol);
    if (it == symbol_to_shard_.end() || it->second >= shards_.size() || !shards_[it->second]) {
        return 0.0;
    }

    return shards_[it->second]->get_follower_ofi(symbol, follower_venue);
}

auto ShardedSignalEngine::total_queue_depth() const -> size_t {
    size_t total = 0;
    for (auto& s : shards_) total += s->queue_depth();
    return total;
}

void ShardedSignalEngine::on_bingx_book(
        const std::string& symbol, double bid, double ask,
        double bid_size, double ask_size, uint64_t ts_local_ms) {
    size_t shard_id = get_shard_id(symbol);
    shards_[shard_id]->on_bingx_book(symbol, bid, ask, bid_size, ask_size, ts_local_ms);
}

void ShardedSignalEngine::on_bingx_trade(
        const std::string& symbol, double price, double size,
        bool is_buyer_maker) {
    size_t shard_id = get_shard_id(symbol);
    shards_[shard_id]->on_bingx_trade(symbol, price, size, is_buyer_maker);
}

void ShardedSignalEngine::on_htx_book(
        const std::string& symbol, double bid, double ask,
        double bid_size, double ask_size, uint64_t ts_local_ms) {
    size_t shard_id = get_shard_id(symbol);
    shards_[shard_id]->on_htx_book(symbol, bid, ask, bid_size, ask_size, ts_local_ms);
}

void ShardedSignalEngine::on_htx_trade(
        const std::string& symbol, double price, double size,
        bool is_buyer_maker) {
    size_t shard_id = get_shard_id(symbol);
    shards_[shard_id]->on_htx_trade(symbol, price, size, is_buyer_maker);
}

// Trade (пустые, если не нужны)
void ShardedSignalEngine::on_bybit_trade(const std::string&, double, double, bool) {}
void ShardedSignalEngine::on_okx_trade(const std::string&, double, double, bool) {}
void ShardedSignalEngine::on_binance_trade(const std::string&, double, double, bool) {}
void ShardedSignalEngine::on_bitunix_trade(const std::string&, double, double, bool) {}

auto ShardedSignalEngine::get_toxic_features(
        const std::string& symbol, const char* venue) const -> CrossVenueSignalEngine::VenueToxicFeatures {
    auto* shard = const_cast<ShardedSignalEngine*>(this)->get_shard_for_symbol(symbol);
    if (shard == nullptr) {
        return CrossVenueSignalEngine::VenueToxicFeatures{};
    }
    return shard->get_toxic_features(symbol, venue);
}

double ShardedSignalEngine::get_trade_flow_imbalance(
        const std::string& symbol, const char* venue) const {
    auto* shard = const_cast<ShardedSignalEngine*>(this)->get_shard_for_symbol(symbol);
    if (!shard) return 0.0;
    return shard->get_trade_flow_imbalance(symbol, venue);
}