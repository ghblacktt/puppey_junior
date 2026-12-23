#pragma once
#include <boost/beast.hpp>
#include <boost/beast/ssl.hpp>
#include <boost/asio.hpp>
#include <boost/asio/ssl.hpp>
#include <functional>
#include <memory>
#include <string>
#include <vector>
#include <atomic>
#include <mutex>
#include "sharded_signal_engine.h"

namespace beast     = boost::beast;
namespace websocket = beast::websocket;
namespace net       = boost::asio;
namespace ssl       = net::ssl;
using tcp           = boost::asio::ip::tcp;

// Колбэки для событий
using OrderCallback = std::function<void(
        const std::string& inst_id,
        const std::string& ord_id,
        const std::string& state,      // live | filled | canceled | partially_filled
        double acc_fill_sz,
        double avg_px,
        const std::string& side,
        uint64_t ts_ms)>;

using FillCallback = std::function<void(
        const std::string& inst_id,
        const std::string& ord_id,
        double fill_sz,
        double fill_px,
        const std::string& side,
        const std::string& exec_type,  // T | M
        uint64_t ts_ms)>;

class OKXWsClient : public std::enable_shared_from_this<OKXWsClient> {
public:
    OKXWsClient(net::io_context& ioc, ssl::context& ctx,
                const std::string& api_key,
                const std::string& api_secret,
                const std::string& passphrase);

    ~OKXWsClient();

    void set_order_callback(OrderCallback cb) { on_order_ = std::move(cb); }
    void set_fill_callback (FillCallback  cb) { on_fill_  = std::move(cb); }

    void run();
    void stop();

    // Публичный API: отправить ордер (thread-safe)
    // ord_type: "market" | "limit" | "post_only" | "ioc"
    // sz: в контрактах для SWAP
    // px: обязателен для limit/post_only/ioc
    // cl_ord_id: необязательный
    void place_order(const std::string& inst_id,
                     const std::string& side,
                     const std::string& ord_type,
                     const std::string& sz,
                     const std::string& px = "",
                     const std::string& td_mode = "cross",
                     const std::string& pos_side = "",
                     const std::string& cl_ord_id = "");

    void cancel_order(const std::string& inst_id,
                      const std::string& ord_id);

private:
    void create_ws();
    void on_resolve(beast::error_code ec, const tcp::resolver::results_type&);
    void on_connect(beast::error_code ec, const tcp::resolver::results_type::endpoint_type);
    void on_ssl_handshake(beast::error_code ec);
    void on_handshake(beast::error_code ec);
    void on_read(beast::error_code ec, std::size_t bytes);
    void on_write(beast::error_code ec, std::size_t);

    void process_message(const char* data, std::size_t size);
    void send_login();
    void send_ping();
    void subscribe_orders();
    void subscribe_fills();

    void do_send(const std::string& msg);

    net::io_context& ioc_;
    ssl::context& ctx_;
    tcp::resolver resolver_;
    std::unique_ptr<websocket::stream<beast::ssl_stream<beast::tcp_stream>>> ws_;
    beast::flat_buffer buffer_;
    net::steady_timer ping_timer_;
    net::steady_timer reconnect_timer_;

    std::string host_ = "ws.okx.com";
    std::string api_key_;
    std::string api_secret_;
    std::string passphrase_;

    std::vector<char> json_buffer_;
    std::atomic<bool> running_{false};
    std::atomic<bool> logged_in_{false};
    int reconnect_attempts_ = 0;

    std::mutex send_mtx_;
    OrderCallback on_order_;
    FillCallback  on_fill_;

    std::atomic<uint64_t> next_msg_id_{1};
};