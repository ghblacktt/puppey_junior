#pragma once
#include <boost/beast.hpp>
#include <boost/beast/ssl.hpp>
#include <boost/asio.hpp>
#include <boost/asio/ssl.hpp>
#include <string>
#include <vector>
#include <memory>
#include <functional>
#include <atomic>

namespace beast     = boost::beast;
namespace websocket = beast::websocket;
namespace net       = boost::asio;
namespace ssl       = net::ssl;
using tcp = boost::asio::ip::tcp;

class HtxPublicWS : public std::enable_shared_from_this<HtxPublicWS> {
public:
    using BookCallback = std::function<void(
            const std::string& symbol, double bid, double ask,
            double bid_size, double ask_size, uint64_t ts_local_ms)>;
    using TradeCallback = std::function<void(
            const std::string& symbol, double price, double size, bool is_buyer_maker)>;

    HtxPublicWS(net::io_context& ioc, ssl::context& ssl_ctx,
                const std::vector<std::string>& symbols);
    ~HtxPublicWS();

    void run();
    void stop();

    void set_book_callback(BookCallback cb) { book_cb_ = std::move(cb); }
    void set_trade_callback(TradeCallback cb) { trade_cb_ = std::move(cb); }

private:
    void connect();
    void on_read(beast::error_code ec, std::size_t bytes);
    void send_subscribe();
    void schedule_reconnect(const std::string& reason);
    void process_message(const std::string& json_str);
    std::string normalize_symbol(const std::string& htx_symbol) const;

    net::io_context& ioc_;
    ssl::context& ssl_ctx_;
    net::ip::tcp::resolver resolver_;
    std::unique_ptr<websocket::stream<beast::ssl_stream<beast::tcp_stream>>> ws_;
    beast::flat_buffer buffer_;
    net::steady_timer reconnect_timer_;

    std::vector<std::string> symbols_; // "BTC-USDT"
    std::string host_;

    BookCallback book_cb_;
    TradeCallback trade_cb_;

    std::atomic<bool>     running_{false};
    std::atomic<uint64_t> gen_{0};
    std::atomic<int>      reconnect_attempts_{0};
};