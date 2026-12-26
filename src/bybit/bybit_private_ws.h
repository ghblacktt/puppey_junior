#pragma once
#include <boost/beast.hpp>
#include <boost/beast/ssl.hpp>
#include <boost/beast/websocket.hpp>
#include <boost/asio.hpp>
#include <boost/asio/ssl.hpp>
#include <string>
#include <memory>
#include <functional>
#include <atomic>
#include <vector>
#include <simdjson.h>

namespace beast     = boost::beast;
namespace websocket = beast::websocket;
namespace net       = boost::asio;
namespace ssl       = net::ssl;
using tcp = boost::asio::ip::tcp;

class BybitPrivateWSClient : public std::enable_shared_from_this<BybitPrivateWSClient> {
public:
    using PositionCallback = std::function<void(const std::string& symbol,
                                                const std::string& side,
                                                double size,
                                                double avg_price,
                                                double unrealized_pnl)>;

    using OrderCallback = std::function<void(const std::string& symbol,
                                             const std::string& order_id,
                                             const std::string& order_link_id,
                                             const std::string& side,
                                             const std::string& order_status,
                                             double qty,
                                             double cum_exec_qty,
                                             double avg_price)>;

    using ExecutionCallback = std::function<void(const std::string& symbol,
                                                 const std::string& order_id,
                                                 const std::string& order_link_id,
                                                 const std::string& side,
                                                 const std::string& exec_id,
                                                 double exec_price,
                                                 double exec_qty,
                                                 double exec_fee,
                                                 const std::string& exec_type,
                                                 bool   is_maker,
                                                 uint64_t exec_time)>;

    using SubscribeCallback = std::function<void()>;

    BybitPrivateWSClient(net::io_context& ioc,
                         ssl::context& ctx,
                         const std::string& api_key,
                         const std::string& api_secret,
                         PositionCallback  on_position,
                         ExecutionCallback on_execution,
                         OrderCallback     on_order,
                         SubscribeCallback on_subscribed);

    void run(const std::string& host = "stream.bybit.com");
    void stop();

private:
    void create_websocket();
    void on_resolve(beast::error_code ec, const tcp::resolver::results_type& results);
    void on_connect(beast::error_code ec);
    void on_ssl_handshake(beast::error_code ec);
    void on_handshake(beast::error_code ec);
    void send_auth();
    void subscribe_topics();
    void subscribe_positions();  // legacy, оставляем для совместимости
    void send_ping();
    void on_write(beast::error_code ec, std::size_t bytes);
    void on_read(beast::error_code ec, std::size_t bytes);
    void process_message(const char* data, std::size_t size);
    void reconnect();
    void on_reconnect_timer(beast::error_code ec);

    uint64_t    current_time_ms() const;
    std::string hmac_sha256(const std::string& data) const;

    net::io_context& ioc_;
    ssl::context&    ctx_;
    tcp::resolver    resolver_;
    net::steady_timer ping_timer_;
    net::steady_timer reconnect_timer_;

    std::unique_ptr<websocket::stream<beast::ssl_stream<beast::tcp_stream>>> ws_;
    beast::flat_buffer buffer_;
    std::vector<char>  json_buffer_;

    std::string api_key_;
    std::string api_secret_;
    std::string host_;

    PositionCallback  on_position_;
    ExecutionCallback on_execution_;
    OrderCallback     on_order_;
    SubscribeCallback on_subscribed_;

    std::atomic<bool> running_{false};
    std::atomic<bool> authenticated_{false};
    int reconnect_attempts_ = 0;
};