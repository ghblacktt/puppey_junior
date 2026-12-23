#pragma once

#include <boost/asio.hpp>
#include <boost/asio/ip/tcp.hpp>
#include <boost/beast.hpp>
#include <boost/beast/websocket/ssl.hpp> // <-- КРИТИЧЕСКИ ВАЖНО для websocket + ssl
#include <boost/asio/ssl.hpp>
#include <vector>
#include <string>
#include <memory>
#include <functional>
#include <set>
#include "cross_venue_signal.h"
#include "sharded_signal_engine.h"

namespace net = boost::asio;
namespace ssl = net::ssl;
namespace beast = boost::beast;
namespace websocket = beast::websocket;
using tcp = net::ip::tcp;

namespace ch { class Writer; }
class ShardedSignalEngine;
class OKXPublicWS : public std::enable_shared_from_this<OKXPublicWS> {
public:
    using BookCallback = std::function<void(const std::string& symbol, double bid, double ask, double bs, double as, uint64_t ts_local_ms)>;
    using TradeCallback = std::function<void(
            const std::string& symbol, double price, double size, bool is_buyer_maker)>;
    OKXPublicWS(net::io_context& ioc, ssl::context& ctx, const std::vector<std::string>& symbols);
    ~OKXPublicWS();
    std::shared_ptr<CrossVenueSignalEngine> signal_engine_;
    void set_signal_engine(std::shared_ptr<CrossVenueSignalEngine> engine) {
        signal_engine_ = engine;
    }
    void run(const std::string& host = "ws.okx.com");
    void stop();
    void set_sharded_engine(std::shared_ptr<ShardedSignalEngine> engine);
    void set_book_callback(BookCallback cb) { on_book_ = std::move(cb); }
    void set_trade_callback(TradeCallback cb) { trade_cb_ = std::move(cb); }
    void set_ch_writer(std::shared_ptr<ch::Writer> writer) { ch_writer_ = std::move(writer); }
private:
    static constexpr size_t kOkxSymbolsPerShard = 200;
    std::shared_ptr<ShardedSignalEngine> sharded_engine_;
    TradeCallback trade_cb_;
    struct Shard {
        std::vector<std::string> symbols;
        std::unique_ptr<websocket::stream<boost::asio::ssl::stream<beast::tcp_stream>>> ws;
        beast::flat_buffer buffer;
        std::unique_ptr<net::steady_timer> ping_timer;
        std::unique_ptr<net::steady_timer> reconnect_timer;
        std::unique_ptr<net::steady_timer> subscribe_timer;
        int reconnect_attempts = 0;
        int successful_reconnects = 0;
        int failed_reconnects = 0;
        uint64_t last_disconnect_time = 0;
        uint64_t last_connect_time = 0;
        std::atomic<uint64_t> last_data_ms{0};
        bool is_reconnecting = false;
        bool is_stopping = false;
        net::any_io_executor strand;
        std::atomic<uint64_t> gen{0};
    };

    void enqueue_write(std::shared_ptr<Shard> shard, std::string msg);
    void do_write(std::shared_ptr<Shard> shard);

    net::io_context& ioc_;
    ssl::context& ctx_;
    tcp::resolver resolver_;
    std::string host_;
    bool running_ = false;

    std::vector<std::shared_ptr<Shard>> shards_;
    std::vector<char> json_buffer_;

    BookCallback on_book_;
    std::shared_ptr<ch::Writer> ch_writer_;

    std::string to_inst_id(const std::string& sym) const;
    std::string from_inst_id(const std::string& inst) const;
    std::set<std::string> valid_instruments_;

    bool load_instruments_from_api();
    void connect_shard(std::shared_ptr<Shard> shard);
    void subscribe_next_batch(std::shared_ptr<Shard> shard, size_t start_idx);
    void send_ping(std::shared_ptr<Shard> shard);
    void on_read(std::shared_ptr<Shard> shard, beast::error_code ec, std::size_t bytes);
    void schedule_reconnect(std::shared_ptr<Shard> shard, const std::string& reason = "unknown");
    void process_message(const char* data, std::size_t size, std::shared_ptr<Shard> shard);
    std::shared_ptr<CrossVenueSignalEngine> engine_;
};