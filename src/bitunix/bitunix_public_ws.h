#pragma once

#include <boost/asio.hpp>
#include <boost/beast.hpp>
#include <boost/asio/ssl.hpp>
#include <vector>
#include <string>
#include <memory>
#include <functional>
#include <unordered_map>
#include <boost/beast/ssl/ssl_stream.hpp>
#include "ch/ch_writer.h"
#include "cross_venue_signal.h"
#include "sharded_signal_engine.h"

namespace beast = boost::beast;
namespace websocket = beast::websocket;
namespace net = boost::asio;
namespace ssl = net::ssl;
using tcp = boost::asio::ip::tcp;
class ShardedSignalEngine;
class BitunixPublicWS : public std::enable_shared_from_this<BitunixPublicWS> {
public:
    void set_sharded_engine(std::shared_ptr<ShardedSignalEngine> engine);
    using BookCallback = std::function<void(const std::string& symbol, double bid, double ask, double bs, double as, uint64_t ts_local_ms)>;
    using TradeCallback = std::function<void(const std::string& symbol, double px, double sz, bool is_buyer_maker)>;
    std::shared_ptr<CrossVenueSignalEngine> signal_engine_;
    BitunixPublicWS(net::io_context& ioc, ssl::context& ctx, const std::vector<std::string>& symbols);
    ~BitunixPublicWS();

    void run(const std::string& host);
    void stop();

    void set_book_callback(BookCallback cb) { on_book_ = std::move(cb); }
    void set_trade_callback(TradeCallback cb) { on_trade_ = std::move(cb); }
    void set_ch_writer(std::shared_ptr<class ch::Writer> writer) { ch_writer_ = std::move(writer); }
    void set_signal_engine(std::shared_ptr<CrossVenueSignalEngine> engine) {
        signal_engine_ = engine;
    }

private:
    static constexpr size_t kBitunixSymbolsPerShard = 100;
    struct Shard {
        std::vector<std::string> symbols;
        std::unique_ptr<websocket::stream<beast::ssl_stream<beast::tcp_stream>>> ws;
        beast::flat_buffer buffer;
        std::unique_ptr<net::steady_timer> ping_timer;
        std::unique_ptr<net::steady_timer> reconnect_timer;
        std::unique_ptr<net::steady_timer> subscribe_delay_timer;
        int reconnect_attempts = 0;
        int successful_reconnects = 0;           // <-- НОВОЕ
        uint64_t last_connect_time = 0;          // <-- НОВОЕ
        std::atomic<uint64_t> last_data_ms{0};
        std::unordered_map<std::string, std::pair<double, double>> last_bbo_;
        bool is_reconnecting = false;
    };

    net::io_context& ioc_;
    ssl::context& ctx_;
    tcp::resolver resolver_;
    std::string host_;
    bool running_ = false;

    std::vector<std::shared_ptr<Shard>> shards_;
    std::shared_ptr<ShardedSignalEngine> sharded_engine_;
    std::vector<char> json_buffer_;
    std::unordered_map<std::string, std::pair<double, double>> last_bbo_;

    BookCallback on_book_;
    TradeCallback on_trade_;
    std::shared_ptr<class ch::Writer> ch_writer_;

    void connect_shard(std::shared_ptr<Shard> shard);
    void subscribe_next(std::shared_ptr<Shard> shard, size_t idx);
    void send_ping(std::shared_ptr<Shard> shard);
    void on_read(std::shared_ptr<Shard> shard, beast::error_code ec);
    void schedule_reconnect(std::shared_ptr<Shard> shard);
    void process_message(const char* data, std::size_t size);
    void schedule_reconnect(std::shared_ptr<Shard> shard, const std::string& reason = "unknown");
    void process_message(const char* data, std::size_t size, std::shared_ptr<Shard> shard);      // <-- НОВОЕ
};