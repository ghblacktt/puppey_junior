#pragma once
#include <boost/beast.hpp>
#include <boost/beast/ssl.hpp>
#include <boost/asio.hpp>
#include <boost/asio/ssl.hpp>
#include <string>
#include <memory>
#include <functional>
#include <atomic>
#include "bingx_api_client.h"

// ═══ Forward declaration — не тянем весь simdjson в заголовок ═══
namespace simdjson { namespace dom { class element; } }

namespace beast     = boost::beast;
namespace http      = beast::http;
namespace websocket = beast::websocket;
namespace net       = boost::asio;
namespace ssl       = net::ssl;
using tcp = boost::asio::ip::tcp;

class BingxPrivateWS : public std::enable_shared_from_this<BingxPrivateWS> {
public:
    struct OrderUpdate {
        std::string symbol;
        std::string side;
        std::string status;       // NEW / PARTIALLY_FILLED / FILLED / CANCELED / EXPIRED
        std::string exec_type;    // NEW / TRADE / CANCELED / ...
        std::string order_id;
        std::string client_order_id;
        double      price = 0.0;
        double      qty   = 0.0;
        double      filled_qty = 0.0;
        double      avg_price  = 0.0;
        bool        is_maker   = false;
        uint64_t    event_time = 0;
    };

    struct BalanceUpdate {
        std::string asset;
        double      balance = 0.0;
        double      equity  = 0.0;
    };

    struct PositionUpdate {
        std::string symbol;
        double      position_amt = 0.0;
        double      entry_price  = 0.0;
        std::string position_side; // LONG / SHORT / BOTH
    };

    using OrderCb    = std::function<void(const OrderUpdate&)>;
    using BalanceCb  = std::function<void(const BalanceUpdate&)>;
    using PositionCb = std::function<void(const PositionUpdate&)>;

    BingxPrivateWS(net::io_context& ioc, ssl::context& ssl_ctx,
                   std::shared_ptr<BingxApiClient> api);
    ~BingxPrivateWS();

    void run();
    void stop();

    void set_order_cb(OrderCb cb)       { order_cb_    = std::move(cb); }
    void set_balance_cb(BalanceCb cb)   { balance_cb_  = std::move(cb); }
    void set_position_cb(PositionCb cb) { position_cb_ = std::move(cb); }

private:
    void connect();
    void on_read(beast::error_code ec, std::size_t bytes);
    void send_pong();
    void schedule_extend();
    void schedule_idle_check();
    void schedule_reconnect(const std::string& reason);
    void process_message(const std::string& json_str);
    void handle_order_trade_update(const simdjson::dom::element& obj);
    void handle_account_update(const simdjson::dom::element& obj);
    void handle_listen_key_expired();

    net::io_context& ioc_;
    ssl::context& ssl_ctx_;
    net::ip::tcp::resolver resolver_;
    std::unique_ptr<websocket::stream<beast::ssl_stream<beast::tcp_stream>>> ws_;
    beast::flat_buffer buffer_;
    net::steady_timer reconnect_timer_;
    net::steady_timer extend_timer_;
    net::steady_timer idle_timer_;             // ← NEW

    std::shared_ptr<BingxApiClient> api_;
    std::string listen_key_;
    std::atomic<bool>     running_{false};
    std::atomic<uint64_t> gen_{0};
    std::atomic<uint64_t> last_event_ms_{0};   // ← NEW

    OrderCb    order_cb_;
    BalanceCb  balance_cb_;
    PositionCb position_cb_;
};