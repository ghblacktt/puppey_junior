#include "bingx_public_ws.h"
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

BingxPublicWS::BingxPublicWS(net::io_context& ioc, ssl::context& ssl_ctx,
                             const std::vector<std::string>& symbols)
        : ioc_(ioc)
        , ssl_ctx_(ssl_ctx)
        , resolver_(net::make_strand(ioc))
        , reconnect_timer_(net::make_strand(ioc))
        , symbols_(symbols) {}

BingxPublicWS::~BingxPublicWS() { stop(); }

void BingxPublicWS::run(const std::string& host) {
    host_ = host;
    running_ = true;
    connect();
}

void BingxPublicWS::connect() {
    if (!running_) return;

    const uint64_t my_gen = ++gen_;

    // ═══ СОЗДАЁМ ws_ ЗДЕСЬ, а не в конструкторе ═══
    ws_ = std::make_unique<websocket::stream<beast::ssl_stream<beast::tcp_stream>>>(
            net::make_strand(ioc_), ssl_ctx_);

    ws_->set_option(websocket::stream_base::timeout::suggested(beast::role_type::client));
    ws_->set_option(websocket::stream_base::decorator(
            [](websocket::request_type& req) {
                req.set(http::field::user_agent, "wsbybit/1.0");
            }));
    beast::get_lowest_layer(*ws_).expires_never();

    auto self = shared_from_this();

    resolver_.async_resolve(
            host_, "443",
            [self, my_gen](beast::error_code ec, const tcp::resolver::results_type& results) {
                // ═══ GUARD: поколение устарело ═══
                if (self->gen_.load(std::memory_order_acquire) != my_gen) return;
                if (!self->running_ || !self->ws_) return;

                if (ec) {
                    self->schedule_reconnect("resolve: " + ec.message());
                    return;
                }

                // ═══ ТЕПЕРЬ ws_ ТОЧНО НЕ NULL ═══
                beast::get_lowest_layer(*self->ws_).expires_after(std::chrono::seconds(15));
                beast::get_lowest_layer(*self->ws_).async_connect(
                        results,
                        [self, my_gen](beast::error_code ec, auto) {
                            if (self->gen_.load() != my_gen) return;
                            if (!self->running_ || !self->ws_) return;
                            if (ec) { self->schedule_reconnect("connect: " + ec.message()); return; }

                            beast::get_lowest_layer(*self->ws_).expires_never();
                            SSL_set_tlsext_host_name(self->ws_->next_layer().native_handle(),
                                                     self->host_.c_str());
                            self->ws_->next_layer().async_handshake(
                                    ssl::stream_base::client,
                                    [self, my_gen](beast::error_code ec) {
                                        if (self->gen_.load() != my_gen) return;
                                        if (!self->running_ || !self->ws_) return;
                                        if (ec) { self->schedule_reconnect("ssl: " + ec.message()); return; }

                                        self->ws_->async_handshake(
                                                self->host_, "/swap-market",
                                                [self, my_gen](beast::error_code ec) {
                                                    if (self->gen_.load() != my_gen) return;
                                                    if (!self->running_ || !self->ws_) return;
                                                    if (ec) { self->schedule_reconnect("handshake: " + ec.message()); return; }

                                                    self->reconnect_attempts_.store(0);
                                                    std::cout << "[BINGX-WS] connected ("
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

void BingxPublicWS::on_read(beast::error_code ec, std::size_t bytes) {
    if (!running_) return;
    if (ec) { schedule_reconnect("read: " + ec.message()); return; }
    auto t0 = std::chrono::steady_clock::now();
    std::string raw = beast::buffers_to_string(buffer_.data());
    buffer_.consume(buffer_.size());

    // GZIP decompress (твоя существующая логика)
    std::string json_str;
    if (raw.size() >= 2 &&
        static_cast<uint8_t>(raw[0]) == 0x1f &&
        static_cast<uint8_t>(raw[1]) == 0x8b) {
        z_stream zs{};
        if (inflateInit2(&zs, 15 + 32) != Z_OK) {
            schedule_reconnect("zlib init");
            return;
        }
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
    } else {
        json_str = raw;
    }

    if (json_str == "Ping" || json_str.find("Ping") == 0) {
        if (ws_ && ws_->is_open()) {
            ws_->text(true);
            ws_->async_write(net::buffer(std::string("Pong")),
                             [](beast::error_code, std::size_t) {});
        }
    } else {
        process_message(json_str);
    }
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

        std::cerr << "[PERF-BINGX-READ] rate=" << (c / 5.0)
                  << "/s avg=" << (c ? double(s) / c : 0.0)
                  << "us max=" << m << "us\n";
    }

    const uint64_t read_gen = gen_.load();
    ws_->async_read(
            buffer_,
            [self = shared_from_this(), read_gen](beast::error_code ec, std::size_t bytes) {
                if (self->gen_.load() != read_gen) return;
                self->on_read(ec, bytes);
            });
}

void BingxPublicWS::schedule_reconnect(const std::string& reason) {
    // В schedule_reconnect, в самом начале:
    static std::atomic<uint64_t> total_reconnects{0};
    auto rc = total_reconnects.fetch_add(1, std::memory_order_relaxed) + 1;
    if (rc % 10 == 0) {
        std::cerr << "[BINGX-RECONNECT-TOTAL] " << rc << " reconnects this run\n";
    }

    if (!running_) return;

    // ═══ Убиваем все pending callbacks от старого поколения ═══
    ++gen_;

    int attempt = reconnect_attempts_.fetch_add(1) + 1;
    std::cerr << "[BINGX-WS] reconnect #" << attempt
              << " reason=" << reason << "\n";

    if (ws_) {
        beast::error_code ec;
        beast::get_lowest_layer(*ws_).socket().close(ec);
        ws_.reset();
    }

    reconnect_timer_.cancel();
    reconnect_timer_.expires_after(std::chrono::seconds(
            std::min(60, 2 * attempt)));
    reconnect_timer_.async_wait([self = shared_from_this()](beast::error_code ec) {
        if (ec || !self->running_) return;
        self->connect();
    });
}

void BingxPublicWS::stop() {
    running_ = false;
    reconnect_timer_.cancel();
    if (ws_) {
        beast::error_code ec;
        ws_->next_layer().next_layer().socket().close(ec);
    }
}

void BingxPublicWS::on_resolve(beast::error_code ec,
                               const net::ip::tcp::resolver::results_type& results) {
    if (!running_) return;
    if (ec) { schedule_reconnect("resolve: " + ec.message()); return; }
    beast::get_lowest_layer(*ws_).expires_after(std::chrono::seconds(15));
    beast::get_lowest_layer(*ws_).async_connect(
            results,
            beast::bind_front_handler(&BingxPublicWS::on_connect, shared_from_this()));
}

void BingxPublicWS::on_connect(
        beast::error_code ec,
        const net::ip::tcp::resolver::results_type::endpoint_type&) {
    if (!running_) return;
    if (ec) { schedule_reconnect("connect: " + ec.message()); return; }
    beast::get_lowest_layer(*ws_).expires_never();
    ws_->set_option(websocket::stream_base::timeout::suggested(beast::role_type::client));
    ws_->set_option(websocket::stream_base::decorator(
            [](websocket::request_type& req) {
                req.set(http::field::user_agent, "wsbybit/1.0");
            }));
    ws_->next_layer().async_handshake(
            ssl::stream_base::client,
            beast::bind_front_handler(&BingxPublicWS::on_ssl_handshake, shared_from_this()));
}

void BingxPublicWS::on_ssl_handshake(beast::error_code ec) {
    if (!running_) return;
    if (ec) { schedule_reconnect("ssl: " + ec.message()); return; }
    // BingX swap WS: /swap-market
    ws_->async_handshake(host_, "/swap-market",
                         beast::bind_front_handler(&BingxPublicWS::on_handshake, shared_from_this()));
}

void BingxPublicWS::on_handshake(beast::error_code ec) {
    if (!running_) return;
    if (ec) { schedule_reconnect("handshake: " + ec.message()); return; }
    send_subscribe();
    ws_->async_read(buffer_,
                    beast::bind_front_handler(&BingxPublicWS::on_read, shared_from_this()));
}

void BingxPublicWS::send_subscribe() {
    if (!ws_ || !ws_->is_open()) {
        std::cerr << "[BINGX-WS] send_subscribe SKIP: ws_="
                  << (ws_ ? "ok" : "null")
                  << " is_open=" << (ws_ && ws_->is_open()) << "\n";
        return;
    }

    auto msgs = std::make_shared<std::vector<std::string>>();
    msgs->reserve(symbols_.size() * 2);

    static std::atomic<int> global_id{0};
    for (const auto& sym : symbols_) {
        int id1 = ++global_id;
        msgs->push_back(R"({"id":")" + std::to_string(id1) +
                        R"(","reqType":"sub","dataType":")" + sym + R"(@bookTicker"})");
        int id2 = ++global_id;
        msgs->push_back(R"({"id":")" + std::to_string(id2) +
                        R"(","reqType":"sub","dataType":")" + sym + R"(@trade"})");
    }

    std::cerr << "[BINGX-WS] send_subscribe: " << symbols_.size()
              << " symbols, " << msgs->size() << " channels\n";

    auto idx = std::make_shared<size_t>(0);
    auto self = shared_from_this();
    auto send_batch = std::make_shared<std::function<void()>>();

    *send_batch = [self, msgs, idx, send_batch]() {
        // ═══ ЯВНЫЕ ЛОГИ для каждого выхода ═══
        if (!self->running_) {
            std::cerr << "[BINGX-BATCH] STOP: running_=false at idx=" << *idx << "\n";
            return;
        }
        if (!self->ws_) {
            std::cerr << "[BINGX-BATCH] STOP: ws_=null at idx=" << *idx << "\n";
            return;
        }
        if (!self->ws_->is_open()) {
            std::cerr << "[BINGX-BATCH] STOP: ws not open at idx=" << *idx
                      << " / " << msgs->size() << "\n";
            return;
        }

        constexpr size_t kBatchSize   = 1;                             // ← было 5
        constexpr auto   kBatchDelay  = std::chrono::milliseconds(2000); // ← было 500 (5 msg / sec)

        if (*idx >= msgs->size()) {
            std::cerr << "[BINGX-WS] send_subscribe complete: "
                      << msgs->size() << " channels sent\n";
            return;
        }

        size_t end = std::min(*idx + kBatchSize, msgs->size());
        std::cerr << "[BINGX-BATCH] sending " << *idx << ".." << end
                  << " / " << msgs->size() << "\n";

        for (size_t i = *idx; i < end; ++i) {
            self->ws_->text(true);
            self->ws_->async_write(
                    net::buffer((*msgs)[i]),
                    [i](beast::error_code ec, std::size_t) {
                        if (ec) {
                            std::cerr << "[BINGX-BATCH-ERR] msg#" << i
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
                    std::cerr << "[BINGX-BATCH] timer ec=" << ec.message() << "\n";
                    return;
                }
                (*send_batch)();
            });
        }
    };

    (*send_batch)();
}

std::string BingxPublicWS::normalize_symbol(const std::string& bingx_symbol) const {
    // "BTC-USDT" -> "BTCUSDT"
    std::string out;
    out.reserve(bingx_symbol.size());
    for (char c : bingx_symbol) {
        if (c != '-') out.push_back(c);
    }
    return out;
}


void BingxPublicWS::process_message(const std::string& json_str) {
    static thread_local simdjson::dom::parser parser;
    auto doc = parser.parse(json_str);
    if (doc.error()) return;

    std::string_view id_sv;
    if (doc["id"].get_string().get(id_sv) == simdjson::SUCCESS) {
        int64_t code = -1;
        std::string_view msg;
        doc["code"].get_int64().get(code);
        doc["msg"].get_string().get(msg);

        static std::atomic<uint64_t> sub_ok{0}, sub_fail{0};
        if (code == 0) {
            auto n = sub_ok.fetch_add(1, std::memory_order_relaxed);
            if (n % 50 == 0)
                std::cerr << "[BINGX-SUB] ok=" << n << "\n";
        } else {
            auto n = sub_fail.fetch_add(1, std::memory_order_relaxed);
            if (n < 10)
                std::cerr << "[BINGX-SUB-FAIL] id=" << id_sv
                          << " code=" << code
                          << " msg=" << msg << "\n";
        }
        return;
    }

    auto data_type = doc["dataType"].get_string();
    if (data_type.error()) return;
    std::string dt = std::string(data_type.value());
    static thread_local std::chrono::steady_clock::time_point last_bbo_log{};
    auto now_tp = std::chrono::steady_clock::now();
    static thread_local uint64_t bbo_c=0;
    static thread_local uint64_t trade_c=0;
    static thread_local uint64_t ping_c=0;
    static thread_local uint64_t other_c=0;
    if (now_tp - last_bbo_log >= std::chrono::seconds(5)) {
        last_bbo_log = now_tp;
        // счётчики по типам за 5s
        std::cerr << "[BINGX-MSG-BREAKDOWN] bbo=" << bbo_c
                  << " trade=" << trade_c
                  << " ping=" << ping_c
                  << " other=" << other_c << "\n";
        bbo_c = trade_c = ping_c = other_c = 0;
    }
    if (dt.find("@bookTicker") != std::string::npos) bbo_c++;
    else if (dt.find("@trade") != std::string::npos) trade_c++;
    else other_c++;

    auto data = doc["data"];
    if (data.error()) return;

    if (dt.find("@bookTicker") != std::string::npos) {
        // BingX bookTicker: { "s":"BTC-USDT", "b":"...", "a":"...", "B":"...", "A":"..." }
        auto s  = data["s"].get_string();
        auto b  = data["b"].get_string();
        auto a  = data["a"].get_string();
        auto B  = data["B"].get_string();
        auto A  = data["A"].get_string();
        if (s.error() || b.error() || a.error() || B.error() || A.error()) return;

        std::string sym = normalize_symbol(std::string(s.value()));
        double bid = safe_stod(std::string(b.value()));
        double ask = safe_stod(std::string(a.value()));
        double bid_sz = safe_stod(std::string(B.value()));
        double ask_sz = safe_stod(std::string(A.value()));
        static std::atomic<uint64_t> bingx_book_count{0};
        auto n = bingx_book_count.fetch_add(1, std::memory_order_relaxed);
        if (bid > 0.0 && ask > 0.0 && book_cb_) {
            book_cb_(sym, bid, ask, bid_sz, ask_sz, now_ms());
        }
        if (book_cb_) {
            static std::atomic<uint64_t> cb_count{0};
            auto m = cb_count.fetch_add(1, std::memory_order_relaxed);
            if (m % 1000 == 0) {
                std::cerr << "[BINGX-BOOK] received=" << m
                          << " sym=" << sym
                          << " bid=" << bid
                          << " ts=" << now_ms() << "\n";
            }
            book_cb_(sym, bid, ask, bid_sz, ask_sz, now_ms());
        }
    } else if (dt.find("@trade") != std::string::npos) {
        // BingX trade: массив или объект; поля: p (price), q (qty), m (is_buyer_maker)
        simdjson::dom::array arr;
        if (data.get_array().get(arr) == simdjson::SUCCESS) {
            for (auto item : arr) {
                auto p = item["p"].get_string();
                auto q = item["q"].get_string();
                auto m = item["m"].get_bool();
                auto s = item["s"].get_string();
                if (p.error() || q.error() || s.error()) continue;
                std::string sym = normalize_symbol(std::string(s.value()));
                double px = safe_stod(std::string(p.value()));
                double sz = safe_stod(std::string(q.value()));
                bool is_bm = m.error() ? false : m.value();
                if (trade_cb_) trade_cb_(sym, px, sz, is_bm);
            }
        } else {
            auto p = data["p"].get_string();
            auto q = data["q"].get_string();
            auto m = data["m"].get_bool();
            auto s = data["s"].get_string();
            if (p.error() || q.error() || s.error()) return;
            std::string sym = normalize_symbol(std::string(s.value()));
            double px = safe_stod(std::string(p.value()));
            double sz = safe_stod(std::string(q.value()));
            bool is_bm = m.error() ? false : m.value();
            if (trade_cb_) trade_cb_(sym, px, sz, is_bm);
        }
    }
}
