#pragma once

#include "ch/ch_writer.h"
#include <boost/asio.hpp>
#include <boost/asio/ssl.hpp>
#include <boost/beast.hpp>
#include <boost/beast/ssl.hpp>
#include <boost/beast/websocket.hpp>
#include <boost/beast/websocket/ssl.hpp>

#include <functional>
#include <memory>
#include <string>
#include <unordered_map>
#include <vector>
#include "true_price/true_price_engine.h"
#include "cross_venue_signal.h"
#include "sharded_signal_engine.h"

namespace net = boost::asio;
namespace ssl = net::ssl;
namespace beast = boost::beast;
namespace websocket = beast::websocket;
using tcp = net::ip::tcp;
class ShardedSignalEngine;
class BinancePublicWS : public std::enable_shared_from_this<BinancePublicWS> {
public:
    void set_sharded_engine(std::shared_ptr<ShardedSignalEngine> engine);
    std::shared_ptr<CrossVenueSignalEngine> signal_engine_;
    using BookCallback = std::function<void(
            const std::string&, double, double, double, double, uint64_t)>;
    using TradeCallback = std::function<void(const std::string&, double, double, bool)>;
    void set_tp_engine(tp::TruePriceEngine* e) { tp_engine_ = e; }
    BinancePublicWS(net::io_context& ioc, ssl::context& ctx,
                    const std::vector<std::string>& symbols);
    ~BinancePublicWS();

    void set_book_callback(BookCallback cb)   { on_book_  = std::move(cb); }
    void set_trade_callback(TradeCallback cb) { on_trade_ = std::move(cb); }
    void set_ch_writer(std::shared_ptr<ch::Writer> w) { ch_writer_ = std::move(w); }
    void set_signal_engine(std::shared_ptr<CrossVenueSignalEngine> engine) {
        signal_engine_ = engine;
    }
    void run();
    void stop();

private:
    std::shared_ptr<ShardedSignalEngine> sharded_engine_;
    enum class Channel { BookTicker, AggTrade };
    struct Connection {
        Channel     channel;
        std::string path_prefix;   // "/public/" or "/market/"
        std::string suffix;        // "@bookTicker" or "@aggTrade"
        std::unique_ptr<websocket::stream<beast::ssl_stream<beast::tcp_stream>>> ws;
        beast::flat_buffer buffer;
        std::unique_ptr<net::steady_timer> reconnect_timer;
        std::unique_ptr<net::steady_timer> ping_timer;
        int  reconnect_attempts = 0;
        bool subscribed = false;
        std::vector<std::string> shard_symbols;
        uint64_t last_data_ms = 0;
        bool is_reconnecting = false;
    };
    std::unordered_map<std::string, double> last_bbo_sz_;
    tp::TruePriceEngine* tp_engine_ = nullptr;
    std::unique_ptr<net::steady_timer> watchdog_timer_;  // ← НОВОЕ
    void start_watchdog();

    std::string build_stream_path(const Connection& c) const;

    void connect_channel(std::shared_ptr<Connection> c);
    void on_resolve(std::shared_ptr<Connection> c, beast::error_code ec,
                    const tcp::resolver::results_type& results);
    void on_connect(std::shared_ptr<Connection> c, beast::error_code ec,
                    const tcp::resolver::results_type::endpoint_type&);
    void on_ssl_handshake(std::shared_ptr<Connection> c, beast::error_code ec);
    void on_ws_handshake(std::shared_ptr<Connection> c, beast::error_code ec);
    void on_read(std::shared_ptr<Connection> c, beast::error_code ec, std::size_t bytes);
    void send_ping(std::shared_ptr<Connection> c);
    void schedule_reconnect(std::shared_ptr<Connection> c);

    void process_message(std::shared_ptr<Connection> c,
                         const char* data, std::size_t size);
    void handle_book_ticker(const char* data, std::size_t size);
    void handle_agg_trade(const char* data, std::size_t size);

    net::io_context& ioc_;
    ssl::context& ctx_;
    std::string host_ = "fstream.binance.com";
    std::vector<std::string> symbols_;

    // BBO cache для is_through
    std::unordered_map<std::string, std::pair<double,double>> last_bbo_;
    std::vector<char> json_buffer_;

    static constexpr size_t kSymbolsPerShard = 70; // ~1400 символов в URL

    std::vector<std::shared_ptr<Connection>> book_conns_;  // Шарды для bookTicker
    std::vector<std::shared_ptr<Connection>> trade_conns_; // Шарды для aggTrade

    void connect_shard(std::vector<std::shared_ptr<Connection>>& conns,
                       size_t shard_idx,
                       Channel ch,
                       std::string prefix,
                       std::string suffix);
    std::string build_stream_path_for_symbols(const std::vector<std::string>& symbols,
                                              const std::string& prefix,
                                              const std::string& suffix) const;

    BookCallback  on_book_;
    TradeCallback on_trade_;
    std::shared_ptr<ch::Writer> ch_writer_;

    bool running_ = false;
};