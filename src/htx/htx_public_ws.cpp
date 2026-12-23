#include "htx_public_ws.h"
#include <zlib.h>
#include <simdjson.h>
#include <iostream>
#include <chrono>

static uint64_t now_ms() {
    return std::chrono::duration_cast<std::chrono::milliseconds>(
            std::chrono::system_clock::now().time_since_epoch()).count();
}

static double safe_stod(std::string_view sv, double fallback = 0.0) {
    if (sv.empty()) return fallback;
    try {
        return std::stod(std::string(sv));
    } catch (...) {
        return fallback;
    }
}

HtxPublicWS::HtxPublicWS(net::io_context& ioc, ssl::context& ssl_ctx,
                         const std::vector<std::string>& symbols)
        : ioc_(ioc)
        , ssl_ctx_(ssl_ctx)
        , resolver_(net::make_strand(ioc))
        , reconnect_timer_(net::make_strand(ioc))
        , symbols_(symbols) {}

HtxPublicWS::~HtxPublicWS() { stop(); }

void HtxPublicWS::run() {
    bool was = running_.exchange(true);
    if (was) return;
    host_ = "api.hbdm.com";
    connect();
}

void HtxPublicWS::stop() {
    if (!running_.exchange(false)) return;
    ++gen_;
    reconnect_timer_.cancel();
    if (ws_) {
        beast::error_code ec;
        beast::get_lowest_layer(*ws_).socket().close(ec);
        ws_.reset();
    }
}

void HtxPublicWS::connect() {
    if (!running_) return;

    reconnect_timer_.cancel();
    const uint64_t my_gen = ++gen_;

    ws_ = std::make_unique<websocket::stream<beast::ssl_stream<beast::tcp_stream>>>(
            net::make_strand(ioc_), ssl_ctx_);

    websocket::stream_base::timeout t;
    ws_->set_option(t);
    beast::get_lowest_layer(*ws_).expires_never();

    auto self = shared_from_this();

    resolver_.async_resolve(
            host_, "443",
            [self, my_gen](beast::error_code ec, const tcp::resolver::results_type& results) {
                if (self->gen_.load() != my_gen) return;
                if (!self->running_ || !self->ws_) return;
                if (ec) { self->schedule_reconnect("resolve: " + ec.message()); return; }

                net::async_connect(
                        self->ws_->next_layer().next_layer().socket(), results,
                        [self, my_gen](beast::error_code ec, auto) {
                            if (self->gen_.load() != my_gen) return;
                            if (!self->running_ || !self->ws_) return;
                            if (ec) { self->schedule_reconnect("connect: " + ec.message()); return; }

                            SSL_set_tlsext_host_name(self->ws_->next_layer().native_handle(),
                                                     self->host_.c_str());
                            self->ws_->next_layer().async_handshake(
                                    ssl::stream_base::client,
                                    [self, my_gen](beast::error_code ec) {
                                        if (self->gen_.load() != my_gen) return;
                                        if (!self->running_ || !self->ws_) return;
                                        if (ec) { self->schedule_reconnect("ssl: " + ec.message()); return; }

                                        self->ws_->async_handshake(
                                                self->host_, "/linear-swap-ws",
                                                [self, my_gen](beast::error_code ec) {
                                                    if (self->gen_.load() != my_gen) return;
                                                    if (!self->running_ || !self->ws_) return;
                                                    if (ec) { self->schedule_reconnect("handshake: " + ec.message()); return; }

                                                    self->reconnect_attempts_.store(0);
                                                    std::cerr << "[HTX-WS] connected ("
                                                              << self->symbols_.size() << " syms)\n";

                                                    self->send_subscribe();

                                                    const uint64_t read_gen = self->gen_.load();
                                                    self->ws_->async_read(
                                                            self->buffer_,
                                                            [self, read_gen](beast::error_code ec, std::size_t bytes) {
                                                                if (self->gen_.load() != read_gen) return;
                                                                self->on_read(ec, bytes);
                                                            });
                                                });
                                    });
                        });
            });
}

void HtxPublicWS::send_subscribe() {
    if (!ws_ || !ws_->is_open()) return;
    auto msgs = std::make_shared<std::vector<std::string>>();
    msgs->reserve(symbols_.size() * 2);

    for (const auto& sym : symbols_) {
        msgs->push_back(R"({"sub":"market.)" + sym + R"(.bbo","id":"bbo_)" + sym + R"("})");

        msgs->push_back(R"({"sub":"market.)" + sym + R"(.trade.detail","id":"trade_)" + sym + R"("})");
    }

    std::cerr << "[HTX-WS] send_subscribe: " << symbols_.size()
              << " symbols, " << msgs->size() << " channels\n";

    auto idx = std::make_shared<size_t>(0);
    auto self = shared_from_this();
    auto send_batch = std::make_shared<std::function<void()>>();

    *send_batch = [self, msgs, idx, send_batch]() {
        // ═══ ЯВНЫЕ ЛОГИ для каждого выхода ═══
        if (!self->running_) {
            std::cerr << "[HTX-BATCH] STOP: running_=false at idx=" << *idx << "\n";
            return;
        }
        if (!self->ws_) {
            std::cerr << "[HTX-BATCH] STOP: ws_=null at idx=" << *idx << "\n";
            return;
        }
        if (!self->ws_->is_open()) {
            std::cerr << "[HTX-BATCH] STOP: ws not open at idx=" << *idx
                      << " / " << msgs->size() << "\n";
            return;
        }

        constexpr size_t kBatchSize   = 1;                             // ← было 5
        constexpr auto   kBatchDelay  = std::chrono::milliseconds(1000); // ← было 500 (5 msg / sec)

        if (*idx >= msgs->size()) {
            std::cerr << "[HTX-WS] send_subscribe complete: "
                      << msgs->size() << " channels sent\n";
            return;
        }

        size_t end = std::min(*idx + kBatchSize, msgs->size());
        std::cerr << "[HTX-BATCH] sending " << *idx << ".." << end
                  << " / " << msgs->size() << "\n";

        for (size_t i = *idx; i < end; ++i) {
            self->ws_->text(true);
            self->ws_->async_write(
                    net::buffer((*msgs)[i]),
                    [i](beast::error_code ec, std::size_t) {
                        if (ec) {
                            std::cerr << "[HTX-BATCH-ERR] msg#" << i
                                      << " ec=" << ec.message() << "\n";
                        }
                    });
        }
        *idx = end;

        if (*idx < msgs->size()) {
            auto timer = std::make_shared<net::steady_timer>(self->ioc_);
            timer->expires_after(kBatchDelay);
            timer->async_wait([send_batch, timer](beast::error_code ec) {
                if (ec) {
                    std::cerr << "[HTX-BATCH] timer ec=" << ec.message() << "\n";
                    return;
                }
                (*send_batch)();
            });
        }
    };

    (*send_batch)();
}

void HtxPublicWS::on_read(beast::error_code ec, std::size_t) {
    if (!running_) return;
    if (ec) { schedule_reconnect("read: " + ec.message()); return; }
    try {
    auto t0 = std::chrono::steady_clock::now();

    std::string raw = beast::buffers_to_string(buffer_.data());
    buffer_.consume(buffer_.size());

    // ═══ HTX: все публичные сообщения GZIP-сжаты ═══
    std::string json_str;
    z_stream zs{};
    if (inflateInit2(&zs, 15 + 32) != Z_OK) { schedule_reconnect("zlib init"); return; }
    zs.next_in  = reinterpret_cast<Bytef*>(raw.data());
    zs.avail_in = static_cast<uInt>(raw.size());
    char out[32768];
    int ret;
    do {
        zs.next_out  = reinterpret_cast<Bytef*>(out);
        zs.avail_out = sizeof(out);
        ret = inflate(&zs, Z_NO_FLUSH);
        if (ret == Z_STREAM_ERROR || ret == Z_NEED_DICT ||
            ret == Z_DATA_ERROR || ret == Z_MEM_ERROR) {
            inflateEnd(&zs);
            schedule_reconnect("gzip inflate");
            return;
        }
        json_str.append(out, sizeof(out) - zs.avail_out);
    } while (zs.avail_out == 0);
    inflateEnd(&zs);

    // ═══ Heartbeat: {"ping": 18212558000} → {"pong": 18212558000} ═══
    static thread_local simdjson::dom::parser parser;
    simdjson::dom::element doc;
        int64_t ping_ts = 0;
        if (parser.parse(json_str).get(doc) == simdjson::SUCCESS &&
            doc["ping"].get_int64().get(ping_ts) == simdjson::SUCCESS) {
            if (!ws_ || !ws_->is_open()) {
                schedule_reconnect("ping: ws dead");
                return;
            }
            std::string pong = R"({"pong":)" + std::to_string(ping_ts) + "}";
            ws_->text(true);
            ws_->async_write(net::buffer(pong), [](beast::error_code, std::size_t) {});
            if (!ws_ || !ws_->is_open()) {
                schedule_reconnect("ws dead before final read");
                return;
            }
            const uint64_t read_gen = gen_.load();
            ws_->async_read(buffer_,
                            [self = shared_from_this(), read_gen](beast::error_code ec, std::size_t bytes) {
                                if (self->gen_.load() != read_gen) return;
                                self->on_read(ec, bytes);
                            });
            return;
        }

    process_message(json_str);

    auto t1 = std::chrono::steady_clock::now();
    auto us = std::chrono::duration_cast<std::chrono::microseconds>(t1 - t0).count();

    static std::atomic<uint64_t> calls{0};
    static std::atomic<uint64_t> sum_us{0};
    static std::atomic<uint64_t> max_us{0};
    static std::atomic<uint64_t> last_log_ms{0};

    calls.fetch_add(1, std::memory_order_relaxed);
    sum_us.fetch_add(us, std::memory_order_relaxed);

    uint64_t prev_max = max_us.load(std::memory_order_relaxed);
    while (us > prev_max &&
           !max_us.compare_exchange_weak(prev_max, us)) {}

    uint64_t now = now_ms();
    uint64_t last = last_log_ms.load(std::memory_order_relaxed);

    if (now - last >= 5000 &&
        last_log_ms.compare_exchange_strong(last, now)) {
        uint64_t c = calls.exchange(0);
        uint64_t s = sum_us.exchange(0);
        uint64_t m = max_us.exchange(0);

        std::cerr << "[PERF-HTX-READ] rate=" << (c / 5.0)
                  << "/s avg=" << (c ? double(s) / c : 0.0)
                  << "us max=" << m << "us\n";
    }

    const uint64_t read_gen = gen_.load();
    ws_->async_read(buffer_,
                    [self = shared_from_this(), read_gen](beast::error_code ec, std::size_t bytes) {
                        if (self->gen_.load() != read_gen) return;
                        self->on_read(ec, bytes);
                    });

    } catch (const std::exception& e) {
        std::cerr << "[HTX-ONREAD-EXC] " << e.what() << "\n";
        try { schedule_reconnect(std::string("on_read exception: ") + e.what()); }
        catch (...) {}
    } catch (...) {
        std::cerr << "[HTX-ONREAD-EXC] unknown\n";
        try { schedule_reconnect("on_read unknown exception"); }
        catch (...) {}
    }
}

void HtxPublicWS::process_message(const std::string& json_str) {
    static thread_local simdjson::dom::parser parser;
    simdjson::dom::element doc;
    if (parser.parse(json_str).get(doc) != simdjson::SUCCESS) return;

    std::string_view ch_sv;
    if (doc["ch"].get_string().get(ch_sv) != simdjson::SUCCESS) return;
    std::string ch(ch_sv);

    // ═══ Ticker ═══
    if (ch.find(".bbo") != std::string::npos) {
        simdjson::dom::element tick;
        if (doc["tick"].get(tick) != simdjson::SUCCESS) return;

        simdjson::dom::array bid_arr, ask_arr;
        if (tick["bid"].get_array().get(bid_arr) != simdjson::SUCCESS) return;
        if (tick["ask"].get_array().get(ask_arr) != simdjson::SUCCESS) return;
        if (bid_arr.size() < 2 || ask_arr.size() < 2) return;

        double bid, bid_sz, ask, ask_sz;
        if (bid_arr.at(0).get_double().get(bid)      != simdjson::SUCCESS) return;
        if (bid_arr.at(1).get_double().get(bid_sz)   != simdjson::SUCCESS) return;
        if (ask_arr.at(0).get_double().get(ask)      != simdjson::SUCCESS) return;
        if (ask_arr.at(1).get_double().get(ask_sz)   != simdjson::SUCCESS) return;

        if (bid > 0.0 && ask > 0.0 && book_cb_) {
            auto pos1 = ch.find('.') + 1;
            auto pos2 = ch.find(".bbo");
            std::string sym = normalize_symbol(ch.substr(pos1, pos2 - pos1));
            book_cb_(sym, bid, ask, bid_sz, ask_sz, now_ms());
        }
    }
        // ═══ Trade detail ═══
    else if (ch.find(".trade.detail") != std::string::npos) {
        simdjson::dom::element tick;
        if (doc["tick"].get(tick) != simdjson::SUCCESS) return;
        simdjson::dom::array data;
        if (tick["data"].get_array().get(data) != simdjson::SUCCESS) return;

        auto pos1 = ch.find('.') + 1;
        auto pos2 = ch.find(".trade");
        std::string sym = normalize_symbol(ch.substr(pos1, pos2 - pos1));

        for (auto item : data) {
            double price = 0, qty = 0;
            std::string_view p, q, dir;
            item["price"].get_string().get(p);
            item["amount"].get_string().get(q);
            item["direction"].get_string().get(dir);
            price = safe_stod(p); qty = safe_stod(q);
            bool is_bm = (dir == "sell"); // sell = buyer is maker
            if (price > 0 && qty > 0 && trade_cb_) {
                trade_cb_(sym, price, qty, is_bm);
            }
        }
    }
}

std::string HtxPublicWS::normalize_symbol(const std::string& htx_symbol) const {
    // "BTC-USDT" → "BTCUSDT"
    std::string out;
    out.reserve(htx_symbol.size());
    for (char c : htx_symbol) if (c != '-') out.push_back(c);
    return out;
}

void HtxPublicWS::schedule_reconnect(const std::string& reason) {
    if (!running_) return;

    ++gen_;

    if (ws_) {
        beast::error_code ec;
        if (ws_->is_open()) ws_->close(websocket::close_code::normal, ec);
        ws_.reset();
    }

    int attempt = ++reconnect_attempts_;
    int delay_s = std::min(30, 2 * attempt);
    std::cerr << "[HTX-WS] reconnect #" << attempt
              << " reason=" << reason
              << " in " << delay_s << "s\n";

    reconnect_timer_.cancel();
    reconnect_timer_.expires_after(std::chrono::seconds(delay_s));
    reconnect_timer_.async_wait(
            [self = shared_from_this()](beast::error_code ec) {
                if (ec || !self->running_) return;
                self->connect();
            });
}