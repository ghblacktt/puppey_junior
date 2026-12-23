#include "bingx_private_ws.h"
#include <zlib.h>
#include <simdjson.h>
#include <iostream>
#include <chrono>

static uint64_t now_ms() {
    return std::chrono::duration_cast<std::chrono::milliseconds>(
            std::chrono::system_clock::now().time_since_epoch()).count();
}

// ═══ Безопасный std::stod — не бросает на пустых / malformed значениях ═══
static double safe_stod(std::string_view sv, double fallback = 0.0) {
    if (sv.empty()) return fallback;
    try {
        return std::stod(std::string(sv));
    } catch (...) {
        return fallback;
    }
}

BingxPrivateWS::BingxPrivateWS(net::io_context& ioc, ssl::context& ssl_ctx,
                               std::shared_ptr<BingxApiClient> api)
        : ioc_(ioc)
        , ssl_ctx_(ssl_ctx)
        , resolver_(net::make_strand(ioc))
        , reconnect_timer_(net::make_strand(ioc))
        , extend_timer_(net::make_strand(ioc))
        , idle_timer_(net::make_strand(ioc))
        , api_(std::move(api)) {}

BingxPrivateWS::~BingxPrivateWS() { stop(); }

// ═══════════════════════════════════════════════════════════════════════
// RUN / STOP
// ═══════════════════════════════════════════════════════════════════════
void BingxPrivateWS::run() {
    bool was_running = running_.exchange(true);
    if (was_running) return;   // уже запущен

    auto key = api_->generate_listen_key();
    if (!key) {
        std::cerr << "[BINGX-PRIV] Failed to generate listenKey\n";
        schedule_reconnect("listenKey_generate_failed");
        return;
    }
    listen_key_ = *key;
    std::cout << "[BINGX-PRIV] listenKey generated\n";
    connect();
}

void BingxPrivateWS::stop() {
    if (!running_.exchange(false)) return;   // уже остановлен

    ++gen_;   // инвалидируем все pending callbacks

    extend_timer_.cancel();
    idle_timer_.cancel();
    reconnect_timer_.cancel();

    if (!listen_key_.empty()) {
        try { api_->delete_listen_key(listen_key_); } catch (...) {}
        listen_key_.clear();
    }

    if (ws_) {
        beast::error_code ec;
        beast::get_lowest_layer(*ws_).socket().close(ec);
        ws_.reset();
    }
}

// ═══════════════════════════════════════════════════════════════════════
// CONNECT — создаёт ws_, resolve → connect → ssl → handshake → read
// ═══════════════════════════════════════════════════════════════════════
void BingxPrivateWS::connect() {
    if (!running_ || listen_key_.empty()) return;

    // ═══ Отменяем pending таймеры перед новым циклом ═══
    extend_timer_.cancel();
    idle_timer_.cancel();

    const uint64_t my_gen = ++gen_;

    ws_ = std::make_unique<websocket::stream<beast::ssl_stream<beast::tcp_stream>>>(
            net::make_strand(ioc_), ssl_ctx_);

    websocket::stream_base::timeout t;
    t.handshake_timeout = std::chrono::seconds(30);
    t.idle_timeout      = std::chrono::seconds(600);
    t.keep_alive_pings  = false;
    ws_->set_option(t);
    beast::get_lowest_layer(*ws_).expires_never();

    last_event_ms_.store(now_ms(), std::memory_order_relaxed);

    auto self = shared_from_this();

    resolver_.async_resolve(
            "open-api-swap.bingx.com", "443",
            [self, my_gen](beast::error_code ec, const tcp::resolver::results_type& results) {
                if (self->gen_.load() != my_gen) return;
                if (!self->running_ || !self->ws_) return;
                if (ec) { self->schedule_reconnect("resolve: " + ec.message()); return; }

                net::async_connect(self->ws_->next_layer().next_layer().socket(), results,
                                   [self, my_gen](beast::error_code ec, auto) {
                                       if (self->gen_.load() != my_gen) return;
                                       if (!self->running_ || !self->ws_) return;
                                       if (ec) { self->schedule_reconnect("connect: " + ec.message()); return; }

                                       SSL_set_tlsext_host_name(self->ws_->next_layer().native_handle(),
                                                                "open-api-swap.bingx.com");
                                       self->ws_->next_layer().async_handshake(ssl::stream_base::client,
                                                                               [self, my_gen](beast::error_code ec) {
                                                                                   if (self->gen_.load() != my_gen) return;
                                                                                   if (!self->running_ || !self->ws_) return;
                                                                                   if (ec) { self->schedule_reconnect("ssl: " + ec.message()); return; }

                                                                                   // BingX private WS: listenKey в query string
                                                                                   std::string target = "/swap-market?listenKey=" + self->listen_key_;
                                                                                   self->ws_->async_handshake("open-api-swap.bingx.com", target,
                                                                                                              [self, my_gen](beast::error_code ec) {
                                                                                                                  if (self->gen_.load() != my_gen) return;
                                                                                                                  if (!self->running_ || !self->ws_) return;
                                                                                                                  if (ec) { self->schedule_reconnect("handshake: " + ec.message()); return; }

                                                                                                                  beast::get_lowest_layer(*self->ws_).expires_never();
                                                                                                                  self->last_event_ms_.store(now_ms(), std::memory_order_relaxed);
                                                                                                                  std::cout << "[BINGX-PRIV] WS connected, listenKey active\n";

                                                                                                                  // Стартуем фоновые циклы
                                                                                                                  self->schedule_extend();
                                                                                                                  self->schedule_idle_check();

                                                                                                                  const uint64_t read_gen = self->gen_.load();
                                                                                                                  self->ws_->async_read(self->buffer_,
                                                                                                                                        [self, read_gen](beast::error_code ec, std::size_t bytes) {
                                                                                                                                            if (self->gen_.load() != read_gen) return;
                                                                                                                                            self->on_read(ec, bytes);
                                                                                                                                        });
                                                                                                              });
                                                                               });
                                   });
            });
}

// ═══════════════════════════════════════════════════════════════════════
// ON_READ — GZIP + Ping/Pong + парсинг
// ═══════════════════════════════════════════════════════════════════════
void BingxPrivateWS::on_read(beast::error_code ec, std::size_t) {
    if (!running_) return;
    if (ec) { schedule_reconnect("read: " + ec.message()); return; }

    // ═══ Обновляем idle-пульс на любом входящем байте ═══
    last_event_ms_.store(now_ms(), std::memory_order_relaxed);

    std::string raw = beast::buffers_to_string(buffer_.data());
    buffer_.consume(buffer_.size());

    // GZIP-декомпрессия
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
        send_pong();
    } else {
        process_message(json_str);
    }

    const uint64_t read_gen = gen_.load();
    ws_->async_read(buffer_,
                    [self = shared_from_this(), read_gen](beast::error_code ec, std::size_t bytes) {
                        if (self->gen_.load() != read_gen) return;
                        self->on_read(ec, bytes);
                    });
}

void BingxPrivateWS::send_pong() {
    if (ws_ && ws_->is_open()) {
        ws_->text(true);
        ws_->async_write(net::buffer(std::string("Pong")),
                         [](beast::error_code, std::size_t) {});
    }
}

// ═══════════════════════════════════════════════════════════════════════
// PROCESS_MESSAGE — диспетчеризация по e
// ═══════════════════════════════════════════════════════════════════════
void BingxPrivateWS::process_message(const std::string& json_str) {
    simdjson::dom::parser parser;
    simdjson::dom::element doc;
    if (parser.parse(json_str).get(doc) != simdjson::SUCCESS) return;

    std::string_view e;
    if (doc["e"].get_string().get(e) != simdjson::SUCCESS) return;

    if      (e == "ORDER_TRADE_UPDATE")  handle_order_trade_update(doc);
    else if (e == "ACCOUNT_UPDATE")      handle_account_update(doc);
    else if (e == "listenKeyExpired")    handle_listen_key_expired();
}

// ═══════════════════════════════════════════════════════════════════════
// ORDER_TRADE_UPDATE — включая is_maker (o.m)
// ═══════════════════════════════════════════════════════════════════════
void BingxPrivateWS::handle_order_trade_update(const simdjson::dom::element& doc) {
    simdjson::dom::element o;
    if (doc["o"].get(o) != simdjson::SUCCESS) return;

    OrderUpdate u;
    std::string_view sv;
    if (o["s"].get_string().get(sv) == simdjson::SUCCESS) u.symbol = std::string(sv);
    if (o["S"].get_string().get(sv) == simdjson::SUCCESS) u.side = std::string(sv);
    if (o["X"].get_string().get(sv) == simdjson::SUCCESS) u.status = std::string(sv);
    if (o["x"].get_string().get(sv) == simdjson::SUCCESS) u.exec_type = std::string(sv);
    if (o["i"].get_string().get(sv) == simdjson::SUCCESS) u.order_id = std::string(sv);
    if (o["c"].get_string().get(sv) == simdjson::SUCCESS) u.client_order_id = std::string(sv);

    // ═══ isMaker ═══
    bool is_maker = false;
    if (o["m"].get_bool().get(is_maker) == simdjson::SUCCESS) u.is_maker = is_maker;

    auto get_double = [](const simdjson::dom::element& parent, const char* key, double& out) {
        std::string_view s;
        if (parent[key].get_string().get(s) == simdjson::SUCCESS) out = safe_stod(s);
    };
    get_double(o, "p",  u.price);
    get_double(o, "q",  u.qty);
    get_double(o, "z",  u.filled_qty);
    get_double(o, "ap", u.avg_price);

    int64_t et = 0;
    if (doc["E"].get_int64().get(et) == simdjson::SUCCESS) u.event_time = et;

    if (order_cb_) order_cb_(u);
}

// ═══════════════════════════════════════════════════════════════════════
// ACCOUNT_UPDATE — safe_stod для всех чисел
// ═══════════════════════════════════════════════════════════════════════
void BingxPrivateWS::handle_account_update(const simdjson::dom::element& doc) {
    simdjson::dom::element a;
    if (doc["a"].get(a) != simdjson::SUCCESS) return;

    // Балансы
    simdjson::dom::array bal_arr;
    if (a["B"].get_array().get(bal_arr) == simdjson::SUCCESS) {
        for (auto item : bal_arr) {
            BalanceUpdate b;
            std::string_view sv;
            if (item["a"].get_string().get(sv) == simdjson::SUCCESS)  b.asset   = std::string(sv);
            if (item["wb"].get_string().get(sv) == simdjson::SUCCESS) b.balance = safe_stod(sv);
            if (item["eq"].get_string().get(sv) == simdjson::SUCCESS) b.equity  = safe_stod(sv);
            if (balance_cb_) balance_cb_(b);
        }
    }

    // Позиции
    simdjson::dom::array pos_arr;
    if (a["P"].get_array().get(pos_arr) == simdjson::SUCCESS) {
        for (auto item : pos_arr) {
            PositionUpdate p;
            std::string_view sv;
            if (item["s"].get_string().get(sv) == simdjson::SUCCESS)  p.symbol        = std::string(sv);
            if (item["ps"].get_string().get(sv) == simdjson::SUCCESS) p.position_side = std::string(sv);
            if (item["pa"].get_string().get(sv) == simdjson::SUCCESS) p.position_amt  = safe_stod(sv);
            if (item["ep"].get_string().get(sv) == simdjson::SUCCESS) p.entry_price   = safe_stod(sv);
            if (position_cb_) position_cb_(p);
        }
    }
}

// ═══════════════════════════════════════════════════════════════════════
// listenKeyExpired — только reconnect, генерация ключа в schedule_reconnect
// ═══════════════════════════════════════════════════════════════════════
void BingxPrivateWS::handle_listen_key_expired() {
    std::cerr << "[BINGX-PRIV] listenKeyExpired — scheduling reconnect\n";
    schedule_reconnect("listenKeyExpired");
}

// ═══════════════════════════════════════════════════════════════════════
// EXTEND — раз в 25 минут, с gen-guard
// ═══════════════════════════════════════════════════════════════════════
void BingxPrivateWS::schedule_extend() {
    if (!running_) return;
    const uint64_t my_gen = gen_.load();

    extend_timer_.expires_after(std::chrono::minutes(25));
    extend_timer_.async_wait([self = shared_from_this(), my_gen](beast::error_code ec) {
        if (ec || !self->running_) return;
        if (self->gen_.load() != my_gen) return;   // ← guard: реконнект произошёл

        if (!self->api_->extend_listen_key(self->listen_key_)) {
            std::cerr << "[BINGX-PRIV] extend failed — regenerating key\n";
            auto key = self->api_->generate_listen_key();
            if (key) {
                self->listen_key_ = *key;
            } else {
                self->schedule_reconnect("extend_failed");
                return;
            }
        } else {
            std::cout << "[BINGX-PRIV] listenKey extended\n";
        }
        self->schedule_extend();
    });
}

// ═══════════════════════════════════════════════════════════════════════
// IDLE CHECK — если 2 минуты ничего не приходило → reconnect
// ═══════════════════════════════════════════════════════════════════════
void BingxPrivateWS::schedule_idle_check() {
    if (!running_) return;
    const uint64_t my_gen = gen_.load();

    idle_timer_.expires_after(std::chrono::seconds(60));
    idle_timer_.async_wait([self = shared_from_this(), my_gen](beast::error_code ec) {
        if (ec || !self->running_) return;
        if (self->gen_.load() != my_gen) return;

        uint64_t now  = now_ms();
        uint64_t last = self->last_event_ms_.load(std::memory_order_relaxed);
        if (last > 0 && now - last > 120'000) {
            std::cerr << "[BINGX-PRIV] idle " << (now - last) << "ms → reconnect\n";
            self->schedule_reconnect("idle_timeout");
            return;
        }
        self->schedule_idle_check();
    });
}

// ═══════════════════════════════════════════════════════════════════════
// RECONNECT — всегда генерирует новый listenKey
// ═══════════════════════════════════════════════════════════════════════
void BingxPrivateWS::schedule_reconnect(const std::string& reason) {
    if (!running_) return;

    ++gen_;   // инвалидируем все pending callbacks

    extend_timer_.cancel();
    idle_timer_.cancel();

    if (ws_) {
        beast::error_code ec;
        if (ws_->is_open()) ws_->close(websocket::close_code::normal, ec);
        ws_.reset();
    }

    reconnect_timer_.cancel();
    reconnect_timer_.expires_after(std::chrono::seconds(5));
    reconnect_timer_.async_wait([self = shared_from_this(), reason](beast::error_code ec) {
        if (ec || !self->running_) return;
        std::cerr << "[BINGX-PRIV] reconnect after: " << reason << "\n";

        // ═══ Всегда новый listenKey ═══
        auto key = self->api_->generate_listen_key();
        if (!key) {
            self->schedule_reconnect("regen_failed");
            return;
        }
        self->listen_key_ = *key;
        self->connect();
    });
}