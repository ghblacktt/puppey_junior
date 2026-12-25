#pragma once
#include "cross_venue_signal.h"
#include <vector>
#include <memory>
#include <unordered_map>
#include <functional>

class ShardedSignalEngine {
public:
    struct Config {
        size_t num_shards = 4;  // Количество шардов
        CrossVenueSignalEngine::Config engine_cfg;
    };
    size_t num_shards() const { return shards_.size(); }

    // Возвращает глубину очередей по каждому шарду
    std::vector<size_t> queue_depths() const {
        std::vector<size_t> v;
        v.reserve(shards_.size());
        for (auto& s : shards_) v.push_back(s->queue_depth());
        return v;
    }
    ShardedSignalEngine(const Config& cfg);
    void set_symbols(const std::vector<std::string>& syms);
    CrossVenueSignalEngine* get_shard_for_symbol(const std::string& symbol);
    void drain_all(uint64_t now_ms);
    // Маршрутизация событий
    void on_bybit_book(const std::string& symbol, double bid, double ask,
                       double bid_size, double ask_size, uint64_t ts_local_ms);
    void on_okx_book(const std::string& symbol, double bid, double ask,
                     double bid_size, double ask_size, uint64_t ts_local_ms);
    void on_binance_book(const std::string& symbol, double bid, double ask,
                         double bid_size, double ask_size, uint64_t ts_local_ms);
    void on_bitunix_book(const std::string& symbol, double bid, double ask,
                         double bid_size, double ask_size, uint64_t ts_local_ms);
    void on_bingx_book(const std::string& symbol, double bid, double ask,
                       double bid_size, double ask_size, uint64_t ts_local_ms);
    void on_bingx_trade(const std::string& symbol, double price, double size,
                        bool is_buyer_maker);
    void on_htx_book(const std::string& symbol, double bid, double ask,
                     double bid_size, double ask_size, uint64_t ts_local_ms);
    void on_htx_trade(const std::string& symbol, double price, double size,
                      bool is_buyer_maker);

    // Trade (если понадобятся)
    void on_bybit_trade(const std::string& symbol, double price, double size, bool is_buyer_maker);
    void on_okx_trade(const std::string& symbol, double price, double size, bool is_buyer_maker);
    void on_binance_trade(const std::string& symbol, double price, double size, bool is_buyer_maker);
    void on_bitunix_trade(const std::string& symbol, double price, double size, bool is_buyer_maker);
    CrossVenueSignalEngine::VenueToxicFeatures get_toxic_features(const std::string& symbol, const char* venue) const;
    double get_trade_flow_imbalance(const std::string& symbol, const char* venue) const;
    // Настройка
    void set_arb_logger(ArbLogger* logger);
    void set_leader_move_callback(std::function<void(const std::string&, int, double, double, double, uint64_t)> cb);

    // Получение шарда по символу
    size_t get_shard_id(const std::string& symbol) const;
    CrossVenueSignalEngine* get_shard(size_t shard_id);
    std::pair<double, double> get_venue_bbo(const std::string& symbol, const char* venue) const;
    CrossVenueSignalEngine::VenueBBOFull
    get_venue_bbo_full(const std::string& symbol, const char* venue) const;
    double get_current_sigma_bps(const std::string& symbol) const;
    double get_follower_toxicity(const std::string& symbol,
                                 const char* follower_venue) const;
    double get_follower_ofi(const std::string& symbol,
                            const char* follower_venue) const;
    size_t total_queue_depth() const;

    ArbLogger* arb_logger() const { return arb_logger_; }
private:
    std::vector<std::unique_ptr<CrossVenueSignalEngine>> shards_;
    std::unordered_map<std::string, size_t> symbol_to_shard_;
    mutable std::recursive_mutex map_mutex_;
    ArbLogger* arb_logger_ = nullptr;
};