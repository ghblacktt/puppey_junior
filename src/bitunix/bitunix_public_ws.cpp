#include "bitunix_public_ws.h"
#include <simdjson.h>
#include <iostream>
#include <sstream>
#include <chrono>
#include <unordered_set>
#include <cstring>
#include "ch/ch_writer.h"
#include "sharded_signal_engine.h"

// Вспомогательная функция, если ch::now_ms() недоступна глобально,
// но в твоем коде она есть, так что используем её.
static inline uint64_t get_now_ms() {
    return std::chrono::duration_cast<std::chrono::milliseconds>(
            std::chrono::system_clock::now().time_since_epoch()).count();
}

BitunixPublicWS::BitunixPublicWS(net::io_context& ioc, ssl::context& ctx,
                                 const std::vector<std::string>& symbols)
        : ioc_(ioc), ctx_(ctx), resolver_(net::make_strand(ioc)) {
    json_buffer_.resize(65536 + simdjson::SIMDJSON_PADDING);

    for (size_t i = 0; i < symbols.size(); i += kBitunixSymbolsPerShard) {
        auto shard = std::make_shared<Shard>();
        size_t end = std::min(i + kBitunixSymbolsPerShard, symbols.size());
        shard->symbols.assign(symbols.begin() + i, symbols.begin() + end);

        shard->ping_timer = std::make_unique<net::steady_timer>(net::make_strand(ioc));
        shard->reconnect_timer = std::make_unique<net::steady_timer>(net::make_strand(ioc));
        shard->subscribe_delay_timer = std::make_unique<net::steady_timer>(net::make_strand(ioc));

        shards_.push_back(shard);
    }
    std::cout << "[BitunixPubWS] Created " << shards_.size() << " shards\n";
}

BitunixPublicWS::~BitunixPublicWS() {
    stop();
}

void BitunixPublicWS::run(const std::string& host) {
    host_ = host;
    running_ = true;

    for (size_t i = 0; i < shards_.size(); ++i) {
        connect_shard(shards_[i]);

        // НОВОЕ: Даём серверу 2 секунды на спокойное подключение следующего шарда
        if (i < shards_.size() - 1) {
            std::cout << "[BitunixPubWS] Waiting 2s before connecting next shard...\n";
            std::this_thread::sleep_for(std::chrono::seconds(2));
        }
    }
}

void BitunixPublicWS::stop() {
    running_ = false;
    for (auto& shard : shards_) {
        if (!shard) continue;
        shard->ping_timer->cancel();
        shard->reconnect_timer->cancel();
        shard->subscribe_delay_timer->cancel();
        if (shard->ws && shard->ws->is_open()) {
            beast::error_code ec;
            shard->ws->close(websocket::close_code::normal, ec);
        }
    }
}

void BitunixPublicWS::connect_shard(std::shared_ptr<Shard> shard) {
    if (!running_ || !shard) return;
    shard->last_data_ms.store(0, std::memory_order_relaxed);
    shard->ws = std::make_unique<websocket::stream<beast::ssl_stream<beast::tcp_stream>>>(
            net::make_strand(ioc_), ctx_);

    websocket::stream_base::timeout t;
    t.handshake_timeout = std::chrono::seconds(30);
    t.idle_timeout      = std::chrono::seconds(600);
    t.keep_alive_pings  = false;
    shard->ws->set_option(t);
    beast::get_lowest_layer(*shard->ws).expires_never();

    resolver_.async_resolve(host_, "443",
                            [self = shared_from_this(), shard](beast::error_code ec, const tcp::resolver::results_type& results) {
                                if (ec || !self->running_) { self->schedule_reconnect(shard, "resolve_failed"); return; }

                                net::async_connect(shard->ws->next_layer().next_layer().socket(), results,
                                                   [self, shard](beast::error_code ec, const tcp::resolver::results_type::endpoint_type) {
                                                       if (ec || !self->running_) { self->schedule_reconnect(shard, "connect_failed"); return; }

                                                       SSL_set_tlsext_host_name(shard->ws->next_layer().native_handle(), self->host_.c_str());
                                                       shard->ws->next_layer().async_handshake(ssl::stream_base::client,
                                                                                               [self, shard](beast::error_code ec) {
                                                                                                   if (ec || !self->running_) { self->schedule_reconnect(shard, "ssl_failed"); return; }

                                                                                                   shard->ws->async_handshake(self->host_, "/public/",
                                                                                                                              [self, shard](beast::error_code ec) {
                                                                                                                                  if (ec || !self->running_) { self->schedule_reconnect(shard, "handshake_failed"); return; }

                                                                                                                                  beast::get_lowest_layer(*shard->ws).expires_never();

                                                                                                                                  shard->reconnect_attempts = 0;
                                                                                                                                  shard->successful_reconnects++;
                                                                                                                                  shard->last_connect_time = get_now_ms();
                                                                                                                                  shard->last_data_ms.store(0, std::memory_order_relaxed); // Сброс пульса

                                                                                                                                  std::cout << "[BitunixPubWS] Shard connected (" << shard->symbols.size()
                                                                                                                                            << " syms) | total_success=" << shard->successful_reconnects << "\n";

                                                                                                                                  shard->ws->async_read(shard->buffer,
                                                                                                                                                        [self, shard](beast::error_code ec, std::size_t) {
                                                                                                                                                            self->on_read(shard, ec);
                                                                                                                                                        });

                                                                                                                                  self->subscribe_next(shard, 0);
                                                                                                                              });
                                                                                               });
                                                   });
                            });
}

void BitunixPublicWS::subscribe_next(std::shared_ptr<Shard> shard, size_t idx) {
    if (!running_ || !shard || !shard->ws) return;
    if (idx >= shard->symbols.size()) {
        send_ping(shard);
        return;
    }

    constexpr size_t kBatch = 20;
    size_t end = std::min(idx + kBatch, shard->symbols.size());

    std::ostringstream msg;
    msg << R"({"op":"subscribe","args":[)";
    bool first = true;
    for (size_t i = idx; i < end; ++i) {
        if (!first) msg << ",";
        first = false;
        msg << R"({"symbol":")" << shard->symbols[i] << R"(","ch":"depth_book1"})";
        msg << R"(,{"symbol":")" << shard->symbols[i] << R"(","ch":"trade"})";
    }
    msg << "]}";

    shard->ws->text(true);
    shard->ws->async_write(net::buffer(msg.str()),
                           [self = shared_from_this(), shard, end](beast::error_code ec, std::size_t) {
                               if (ec || !self->running_) return;
                               if (end < shard->symbols.size()) {
                                   shard->subscribe_delay_timer->expires_after(std::chrono::milliseconds(500));
                                   shard->subscribe_delay_timer->async_wait(
                                           [self, shard, end](beast::error_code ec2) {
                                               if (!ec2 && self->running_) self->subscribe_next(shard, end);
                                           });
                               } else {
                                   self->send_ping(shard);
                               }
                           });
}

void BitunixPublicWS::send_ping(std::shared_ptr<Shard> shard) {
    if (!running_ || !shard || !shard->ws) return;

    uint64_t now = get_now_ms();
    uint64_t last_data = shard->last_data_ms.load(std::memory_order_relaxed);

    // Оставляем проверку на 60 секунд, но теперь она сработает только при реальном обрыве
    if (last_data > 0 && (now - last_data) > 60000) {
        std::cerr << "[BitunixPubWS] ⚠️ DATA STALL! No updates for "
                  << (now - last_data) / 1000 << "s. Forcing reconnect.\n";
        schedule_reconnect(shard, "data_stall_60s");
        return;
    }

    // ОТПРАВЛЯЕМ ТОЛЬКО JSON PING, КАК ТРЕБУЕТ ДОКУМЕНТАЦИЯ BITUNIX
    // Никакого shard->ws->async_ping()!
    uint64_t ts = std::chrono::duration_cast<std::chrono::seconds>(
            std::chrono::system_clock::now().time_since_epoch()).count();

    std::string msg = "{\"op\":\"ping\",\"ping\":" + std::to_string(ts) + "}";

    shard->ws->text(true);
    shard->ws->async_write(net::buffer(msg),
                           [self = shared_from_this(), shard](beast::error_code ec, std::size_t) {
                               if (ec || !self->running_ || !shard->ws) {
                                   std::cerr << "[BitunixPubWS] JSON ping failed: " << ec.message() << "\n";
                                   return;
                               }

                               static std::atomic<uint64_t> ping_count{0};
                               if (++ping_count % 3 == 0) {
                                   uint64_t last_data = shard->last_data_ms.load(std::memory_order_relaxed);
                                   uint64_t stall = (last_data > 0) ? (get_now_ms() - last_data) : 999999;
                                   std::cout << "[BitunixPubWS] Heartbeat OK (JSON ping) | Data age: " << stall << "ms\n";
                               }

                               // Следующий пинг через 15 секунд (чаще, чтобы сервер точно не сбрасывал нас)
                               shard->ping_timer->expires_after(std::chrono::seconds(3));
                               shard->ping_timer->async_wait([self, shard](beast::error_code ec3) {
                                   if (!ec3 && self->running_) self->send_ping(shard);
                               });
                           });
}

void BitunixPublicWS::on_read(std::shared_ptr<Shard> shard, beast::error_code ec) {
    if (!running_ || !shard || !shard->ws) return;
    if (ec) {
        schedule_reconnect(shard, ec.message());
        return;
    }

    auto buffers = shard->buffer.data();
    if (buffers.size() > 0) {
        auto t0 = std::chrono::steady_clock::now();
        process_message(static_cast<const char*>(buffers.data()), buffers.size(), shard);

        // 2. НОВОЕ: Мгновенно обрабатываем накопленные в очередях события
        auto t1 = std::chrono::steady_clock::now();

        auto us = std::chrono::duration_cast<std::chrono::microseconds>(t1 - t0).count();

        static std::atomic<uint64_t> calls{0};
        static std::atomic<uint64_t> sum_us{0};
        static std::atomic<uint64_t> max_us{0};
        static std::atomic<uint64_t> last_log_ms{0};

        calls.fetch_add(1, std::memory_order_relaxed);
        sum_us.fetch_add(us, std::memory_order_relaxed);

        uint64_t prev_max = max_us.load(std::memory_order_relaxed);
        while (us > prev_max && !max_us.compare_exchange_weak(prev_max, us)) {}

        uint64_t now = get_now_ms();
        uint64_t last = last_log_ms.load(std::memory_order_relaxed);

        if (now - last >= 5000 && last_log_ms.compare_exchange_strong(last, now)) {
            uint64_t c = calls.exchange(0);
            uint64_t s = sum_us.exchange(0);
            uint64_t m = max_us.exchange(0);

            std::cout << "[PERF-BITUNIX-READ] rate=" << (c / 5.0)
                      << "/s avg=" << (c ? double(s) / c : 0.0)
                      << "us max=" << m << "us\n";
        }
    }
    shard->buffer.consume(buffers.size());

    shard->ws->async_read(shard->buffer,
                          [self = shared_from_this(), shard](beast::error_code ec, std::size_t) {
                              self->on_read(shard, ec);
                          });
}

void BitunixPublicWS::schedule_reconnect(std::shared_ptr<Shard> shard, const std::string& reason) {
    if (!running_ || !shard) return;

    if (shard->is_reconnecting) return;
    shard->is_reconnecting = true;

    uint64_t now = get_now_ms();
    uint64_t uptime = (shard->last_connect_time > 0) ? (now - shard->last_connect_time) : 0;

    shard->reconnect_attempts++;
    int delay = std::min(2 * (1 << (shard->reconnect_attempts - 1)), 30);

    std::cerr << "[BitunixPubWS] Shard disconnect: " << reason
              << " | uptime=" << uptime << "ms"
              << " | attempt=" << shard->reconnect_attempts
              << " | reconnect in " << delay << "s\n";

    if (shard->ws) {
        beast::error_code ec;
        if (shard->ws->is_open()) shard->ws->close(websocket::close_code::normal, ec);
        shard->ws.reset();
    }

    shard->reconnect_timer->expires_after(std::chrono::seconds(delay));
    shard->reconnect_timer->async_wait(
            [self = shared_from_this(), shard](beast::error_code ec) {
                shard->is_reconnecting = false;
                if (!ec && self->running_) self->connect_shard(shard);
            });
}

void BitunixPublicWS::process_message(const char* data, std::size_t size, std::shared_ptr<Shard> shard) {
    // РЕНТГЕН: Логируем первые 3 уникальных сообщения, чтобы видеть, что шлет сервер
    static std::unordered_set<std::string> logged_msgs;
    std::string raw(data, std::min(size, (std::size_t)200));
    std::string key = raw.substr(0, 60);
    if (logged_msgs.size() < 5 && logged_msgs.insert(key).second) {
        std::cout << "[Bitunix-IN] " << raw << "\n";
    }

    if (size + simdjson::SIMDJSON_PADDING > json_buffer_.capacity())
        json_buffer_.resize(size + simdjson::SIMDJSON_PADDING);
    std::memcpy(json_buffer_.data(), data, size);

    simdjson::dom::parser parser;
    simdjson::dom::element doc;
    if (parser.parse(json_buffer_.data(), size, size).get(doc) != simdjson::SUCCESS) return;

    std::string_view op;
    if (doc["op"].get_string().get(op) == simdjson::SUCCESS) {
        return;
    }

    if (op == "ping") {
        uint64_t ping_val = 0;
        if (doc["ping"].get_uint64().get(ping_val) == simdjson::SUCCESS) {
            // Ответ должен содержать op: "ping" и pong: <значение>
            std::string pong_msg = "{\"op\":\"ping\",\"pong\":" + std::to_string(ping_val) + "}";
            shard->ws->text(true);
            shard->ws->async_write(net::buffer(pong_msg), [](beast::error_code, std::size_t) {});
        }
        return;
    }

    std::string_view ch;
    if (doc["ch"].get_string().get(ch) != simdjson::SUCCESS) return;

    std::string_view symbol;
    if (doc["symbol"].get_string().get(symbol) != simdjson::SUCCESS) return;

    simdjson::dom::element data_el;
    if (doc["data"].get(data_el) != simdjson::SUCCESS) return;

    if (ch == "depth_book1") {
        simdjson::dom::array bids, asks;
        if (data_el["b"].get_array().get(bids) != simdjson::SUCCESS) return;
        if (data_el["a"].get_array().get(asks) != simdjson::SUCCESS) return;

        auto parse_top = [](simdjson::dom::array arr, double& price, double& size) -> bool {
            for (auto el : arr) {
                simdjson::dom::array pair;
                if (el.get_array().get(pair) != simdjson::SUCCESS) continue;
                if (pair.size() < 2) continue;
                std::string_view p, q;
                if (pair.at(0).get_string().get(p) == simdjson::SUCCESS &&
                    pair.at(1).get_string().get(q) == simdjson::SUCCESS) {
                    price = std::strtod(p.data(), nullptr);
                    size  = std::strtod(q.data(), nullptr);
                    return price > 0.0;
                }
            }
            return false;
        };

        double bid = 0, ask = 0, bs = 0, as = 0;
        bool ok_b = parse_top(bids, bid, bs);
        bool ok_a = parse_top(asks, ask, as);
        if (!ok_b || !ok_a) return;

        uint64_t ts_local = ch::now_ms();
        if (on_book_) on_book_(std::string(symbol), bid, ask, bs, as, ts_local);
        shard->last_bbo_[std::string(symbol)] = {bid, ask};

        // НОВОЕ: Обновляем "пульс" данных
        shard->last_data_ms.store(ts_local, std::memory_order_relaxed);

        if (ch_writer_) {
            uint64_t ts_ev = 0;
            (void)doc["ts"].get_uint64().get(ts_ev);
            ch_writer_->push_book(ch::VenueBitunix, std::string(symbol),
                                  ch::now_ms(), ts_ev, bid, ask, bs, as);
        }
        return;
    }

    if (ch == "trade") {
        auto parse_one = [&](simdjson::dom::element trade_el) {
            std::string_view p_str, v_str, side_str;

            if (trade_el["p"].get_string().get(p_str) != simdjson::SUCCESS &&
                trade_el["price"].get_string().get(p_str) != simdjson::SUCCESS) return;

            if (trade_el["v"].get_string().get(v_str) != simdjson::SUCCESS &&
                trade_el["qty"].get_string().get(v_str) != simdjson::SUCCESS &&
                trade_el["volume"].get_string().get(v_str) != simdjson::SUCCESS &&
                trade_el["size"].get_string().get(v_str) != simdjson::SUCCESS) return;

            double px = std::strtod(p_str.data(), nullptr);
            double sz = std::strtod(v_str.data(), nullptr);
            if (px <= 0 || sz <= 0) return;

            bool is_buyer_maker = false;
            if (trade_el["s"].get_string().get(side_str) == simdjson::SUCCESS) {
                is_buyer_maker = (side_str == "sell" || side_str == "SELL" || side_str == "Sell");
            } else if (trade_el["side"].get_string().get(side_str) == simdjson::SUCCESS) {
                is_buyer_maker = (side_str == "SELL" || side_str == "Sell" || side_str == "sell");
            } else if (trade_el["S"].get_string().get(side_str) == simdjson::SUCCESS) {
                is_buyer_maker = (side_str == "Sell" || side_str == "SELL");
            }

            auto bbo_it = shard->last_bbo_.find(std::string(symbol));
            double bbo_bid = bbo_it != shard->last_bbo_.end() ? bbo_it->second.first  : 0.0;
            double bbo_ask = bbo_it != shard->last_bbo_.end() ? bbo_it->second.second : 0.0;

            bool is_through = false;
            if (bbo_bid > 0 && bbo_ask > 0) {
                if (!is_buyer_maker && px > bbo_ask) is_through = true;
                if ( is_buyer_maker && px < bbo_bid) is_through = true;
            }

            if (ch_writer_) {
                uint64_t ts_event = 0;
                (void)doc["ts"].get_uint64().get(ts_event);
                uint64_t tid_hash = ch::fnv1a(
                        "bnx|" + std::string(symbol) + "|" + std::to_string(ts_event)
                        + "|" + std::to_string(px) + "|" + std::to_string(sz)
                        + "|" + (is_buyer_maker ? "S" : "B"));

                ch_writer_->push_trade(ch::VenueBitunix, std::string(symbol),
                                       ch::now_ms(), ts_event,
                                       px, sz,
                                       is_buyer_maker ? -1 : +1,
                                       is_through ? 1 : 0,
                                       tid_hash,
                                       bbo_bid, bbo_ask);
            }

            if (on_trade_) on_trade_(std::string(symbol), px, sz, is_buyer_maker);

            // НОВОЕ: Обновляем "пульс" данных и на трейдах
            shard->last_data_ms.store(ch::now_ms(), std::memory_order_relaxed);
        };

        simdjson::dom::array arr;
        if (data_el.get_array().get(arr) == simdjson::SUCCESS) {
            for (auto el : arr) parse_one(el);
        } else {
            simdjson::dom::object obj;
            if (data_el.get_object().get(obj) == simdjson::SUCCESS) {
                parse_one(data_el);
            }
        }
        return;
    }
}

void BitunixPublicWS::set_sharded_engine(std::shared_ptr<ShardedSignalEngine> engine) {
    sharded_engine_ = engine;
}