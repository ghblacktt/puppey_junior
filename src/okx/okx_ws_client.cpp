#include "okx_ws_client.h"
#include "okx_utils.h"
#include <simdjson.h>
#include <iostream>
#include <sstream>
#include <iomanip>
#include <cstring>
#include "sharded_signal_engine.h"


OKXWsClient::OKXWsClient(net::io_context& ioc, ssl::context& ctx,
                         const std::string& api_key,
                         const std::string& api_secret,
                         const std::string& passphrase)
        : ioc_(ioc), ctx_(ctx),
          resolver_(net::make_strand(ioc)),
          ping_timer_(net::make_strand(ioc)),
          reconnect_timer_(net::make_strand(ioc)),
          api_key_(api_key), api_secret_(api_secret), passphrase_(passphrase) {
    json_buffer_.resize(65536 + simdjson::SIMDJSON_PADDING);
}

OKXWsClient::~OKXWsClient() {
    stop();
}

void OKXWsClient::run() {
    running_ = true;
    create_ws();
    resolver_.async_resolve(host_, "8443",
                            beast::bind_front_handler(&OKXWsClient::on_resolve, shared_from_this()));
}

void OKXWsClient::stop() {
    running_ = false;
    ping_timer_.cancel();
    reconnect_timer_.cancel();
    if (ws_) {
        beast::error_code ec;
        if (ws_->is_open()) ws_->close(websocket::close_code::normal, ec);
        ws_.reset();
    }
}

void OKXWsClient::create_ws() {
    ws_ = std::make_unique<websocket::stream<beast::ssl_stream<beast::tcp_stream>>>(
            net::make_strand(ioc_), ctx_);
    websocket::stream_base::timeout t;
    t.handshake_timeout = std::chrono::seconds(30);
    t.idle_timeout      = std::chrono::seconds(60);
    t.keep_alive_pings  = false;
    ws_->set_option(t);
    beast::get_lowest_layer(*ws_).expires_never();
    ws_->set_option(websocket::stream_base::decorator(
            [](websocket::request_type& req) {
                req.set(boost::beast::http::field::user_agent, "HFT-Cpp-OKX-WS");
            }));
}

void OKXWsClient::on_resolve(beast::error_code ec,
                             const tcp::resolver::results_type& results) {
    if (ec) { reconnect_timer_.expires_after(std::chrono::seconds(5));
        reconnect_timer_.async_wait([self = shared_from_this()](auto e){
            if (!e && self->running_) self->run(); });
        return; }
    net::async_connect(ws_->next_layer().next_layer().socket(), results,
                       beast::bind_front_handler(&OKXWsClient::on_connect, shared_from_this()));
}

void OKXWsClient::on_connect(beast::error_code ec,
                             const tcp::resolver::results_type::endpoint_type) {
    if (ec) { reconnect_timer_.expires_after(std::chrono::seconds(5));
        reconnect_timer_.async_wait([self = shared_from_this()](auto e){
            if (!e && self->running_) self->run(); });
        return; }
    if (!SSL_set_tlsext_host_name(ws_->next_layer().native_handle(), host_.c_str())) {
        return;
    }
    ws_->next_layer().async_handshake(ssl::stream_base::client,
                                      beast::bind_front_handler(&OKXWsClient::on_ssl_handshake, shared_from_this()));
}

void OKXWsClient::on_ssl_handshake(beast::error_code ec) {
    if (ec) return;
    ws_->async_handshake(host_, "/ws/v5/private",
                         beast::bind_front_handler(&OKXWsClient::on_handshake, shared_from_this()));
}

void OKXWsClient::on_handshake(beast::error_code ec) {
    if (ec) return;
    reconnect_attempts_ = 0;
    std::cout << "[OKX-WS] connected\n";
    ws_->async_read(buffer_,
                    beast::bind_front_handler(&OKXWsClient::on_read, shared_from_this()));
    send_login();
    send_ping();
}

void OKXWsClient::send_login() {
    do_send(okx::make_login_msg(api_key_, api_secret_, passphrase_));
}

void OKXWsClient::send_ping() {
    if (!running_ || !ws_) return;
    do_send("ping");
    ping_timer_.expires_after(std::chrono::seconds(25));
    ping_timer_.async_wait([self = shared_from_this()](beast::error_code ec) {
        if (!ec && self->running_) self->send_ping();
    });
}

void OKXWsClient::do_send(const std::string& msg) {
    std::lock_guard<std::mutex> lk(send_mtx_);
    if (!ws_ || !ws_->is_open()) return;
    ws_->text(true);
    ws_->async_write(net::buffer(msg),
                     beast::bind_front_handler(&OKXWsClient::on_write, shared_from_this()));
}

void OKXWsClient::on_write(beast::error_code ec, std::size_t) {
    if (ec) std::cerr << "[OKX-WS] write error: " << ec.message() << "\n";
}

void OKXWsClient::on_read(beast::error_code ec, std::size_t bytes) {
    if (ec) {
        if (running_) {
            reconnect_timer_.expires_after(std::chrono::seconds(5));
            reconnect_timer_.async_wait([self = shared_from_this()](auto e) {
                if (!e && self->running_) { self->create_ws();
                    self->resolver_.async_resolve(self->host_, "8443",
                                                  beast::bind_front_handler(&OKXWsClient::on_resolve, self)); }
            });
        }
        return;
    }
    auto buffers = buffer_.data();
    if (buffers.size() > 0)
        process_message(static_cast<const char*>(buffers.data()), buffers.size());
    buffer_.consume(bytes);
    ws_->async_read(buffer_,
                    beast::bind_front_handler(&OKXWsClient::on_read, shared_from_this()));
}

void OKXWsClient::subscribe_orders() {
    do_send(R"({"op":"subscribe","args":[{"channel":"orders","instType":"SWAP"}]})");
}

void OKXWsClient::subscribe_fills() {
    do_send(R"({"op":"subscribe","args":[{"channel":"fills","instType":"SWAP"}]})");
}

// ── Обработка входящих сообщений ──────────────────────────────
void OKXWsClient::process_message(const char* data, std::size_t size) {
    // pong
    if (size == 4 && std::memcmp(data, "pong", 4) == 0) return;

    simdjson::dom::parser parser;
    simdjson::dom::element doc;
    if (parser.parse(data, size, size).get(doc) != simdjson::SUCCESS) return;

    // login response / subscribe response / error
    std::string_view event;
    if (doc["event"].get_string().get(event) == simdjson::SUCCESS) {
        if (event == "login") {
            std::string_view code;
            doc["code"].get_string().get(code);
            if (code == "0") {
                logged_in_ = true;
                std::cout << "[OKX-WS] logged in\n";
                subscribe_orders();
                subscribe_fills();
            } else {
                std::cerr << "[OKX-WS] login failed: " << code << "\n";
            }
        } else if (event == "subscribe") {
            std::string_view ch;
            doc["arg"]["channel"].get_string().get(ch);
            std::cout << "[OKX-WS] subscribed: " << ch << "\n";
        } else if (event == "error") {
            std::string_view code, msg;
            doc["code"].get_string().get(code);
            doc["msg"].get_string().get(msg);
            std::cerr << "[OKX-WS] error: " << code << " " << msg << "\n";
        }
        return;
    }

    // ack на place_order
    std::string_view op;
    if (doc["op"].get_string().get(op) == simdjson::SUCCESS && op == "order") {
        std::string_view code, msg;
        doc["code"].get_string().get(code);
        doc["msg"].get_string().get(msg);
        if (code != "0") {
            std::cerr << "[OKX-WS] order ack error: " << code << " " << msg << "\n";
            return;
        }
        simdjson::dom::array data_arr;
        if (doc["data"].get_array().get(data_arr) == simdjson::SUCCESS) {
            for (auto item : data_arr) {
                std::string_view ord_id, s_code, s_msg;
                item["ordId"].get_string().get(ord_id);
                item["sCode"].get_string().get(s_code);
                item["sMsg"].get_string().get(s_msg);
                if (s_code == "0") {
                    std::cout << "[OKX-WS] order placed: " << ord_id << "\n";
                } else {
                    std::cerr << "[OKX-WS] order failed: " << s_code << " " << s_msg << "\n";
                }
            }
        }
        return;
    }

    // push из канала orders / fills
    std::string_view channel;
    if (doc["arg"]["channel"].get_string().get(channel) != simdjson::SUCCESS) return;

    simdjson::dom::array data_arr;
    if (doc["data"].get_array().get(data_arr) != simdjson::SUCCESS) return;

    if (channel == "orders" && on_order_) {
        for (auto item : data_arr) {
            std::string_view inst_id, ord_id, state, side;
            item["instId"].get_string().get(inst_id);
            item["ordId"].get_string().get(ord_id);
            item["state"].get_string().get(state);
            item["side"].get_string().get(side);

            double acc_fill = 0.0, avg_px = 0.0;
            std::string_view s;
            if (item["accFillSz"].get_string().get(s) == simdjson::SUCCESS)
                acc_fill = std::strtod(s.data(), nullptr);
            if (item["avgPx"].get_string().get(s) == simdjson::SUCCESS)
                avg_px = std::strtod(s.data(), nullptr);

            uint64_t ts = 0;
            if (item["uTime"].get_string().get(s) == simdjson::SUCCESS)
                ts = std::strtoull(s.data(), nullptr, 10);

            on_order_(std::string(inst_id), std::string(ord_id),
                      std::string(state), acc_fill, avg_px,
                      std::string(side), ts);
        }
    } else if (channel == "fills" && on_fill_) {
        for (auto item : data_arr) {
            std::string_view inst_id, ord_id, side, exec_type;
            item["instId"].get_string().get(inst_id);
            item["ordId"].get_string().get(ord_id);
            item["side"].get_string().get(side);
            item["execType"].get_string().get(exec_type);

            double fill_sz = 0.0, fill_px = 0.0;
            std::string_view s;
            if (item["fillSz"].get_string().get(s) == simdjson::SUCCESS)
                fill_sz = std::strtod(s.data(), nullptr);
            if (item["fillPx"].get_string().get(s) == simdjson::SUCCESS)
                fill_px = std::strtod(s.data(), nullptr);

            uint64_t ts = 0;
            if (item["ts"].get_string().get(s) == simdjson::SUCCESS)
                ts = std::strtoull(s.data(), nullptr, 10);

            on_fill_(std::string(inst_id), std::string(ord_id),
                     fill_sz, fill_px, std::string(side),
                     std::string(exec_type), ts);
        }
    }
}

// ── Публичный API: place_order ────────────────────────────────
void OKXWsClient::place_order(const std::string& inst_id,
                              const std::string& side,
                              const std::string& ord_type,
                              const std::string& sz,
                              const std::string& px,
                              const std::string& td_mode,
                              const std::string& pos_side,
                              const std::string& cl_ord_id) {
    if (!logged_in_) {
        std::cerr << "[OKX-WS] place_order before login — dropped\n";
        return;
    }

    uint64_t msg_id = next_msg_id_.fetch_add(1);
    std::ostringstream body;
    body << R"({"instId":")" << inst_id
         << R"(","tdMode":")" << td_mode
         << R"(","side":")" << side
         << R"(","ordType":")" << ord_type
         << R"(","sz":")" << sz;

    if (!px.empty())
        body << R"(,"px":")" << px << R"(")";
    if (!pos_side.empty())
        body << R"(,"posSide":")" << pos_side << R"(")";
    if (!cl_ord_id.empty())
        body << R"(,"clOrdId":")" << cl_ord_id << R"(")";
    body << "}";

    std::ostringstream msg;
    msg << R"({"id":")" << msg_id << R"(","op":"order","args":[)"
        << body.str() << "]}";

    do_send(msg.str());
}

void OKXWsClient::cancel_order(const std::string& inst_id,
                               const std::string& ord_id) {
    if (!logged_in_) return;
    uint64_t msg_id = next_msg_id_.fetch_add(1);
    std::ostringstream msg;
    msg << R"({"id":")" << msg_id << R"(","op":"cancel-order","args":[{"instId":")"
        << inst_id << R"(","ordId":")" << ord_id << R"("}]})";
    do_send(msg.str());
}