#include "okx_public_ws.h"
#include "ch/ch_writer.h" // <-- КРИТИЧЕСКИ ВАЖНО для ch::Writer и ch::VenueOKX
#include <simdjson.h>
#include <iostream>
#include <sstream>
#include <chrono>
#include <cstring>
#include <algorithm>
#include <cstdlib>
#include <unordered_set>
#include <curl/curl.h>
#include <vector>
#include "sharded_signal_engine.h"
// Символы, которых НЕТ на OKX (получены из логов ошибок 60018)
static const std::unordered_set<std::string> OKX_BLACKLIST = {
        "1000PEPEUSDT", "1000RATSUSDT", "1000XECUSDT", "ANTUSDT", "ARIAUSDT",
        "AVAAIUSDT", "BANKUSDT", "BEAMUSDT", "BIRBUSDT", "BLESSUSDT",
        "VELOUSDT", "VETUSDT", "XAUTUSDT", "XCNUSDT", "XMRUSDT",
        "XVGUSDT", "ZEREBROUSDT", "BNCUSDT", "BSVUSDT", "CKBUSDT",
        "CONLUSDT", "DRVUSDT", "EDUUSDT", "ELSAUSDT", "ERAUSDT",
        "ESPORTSUSDT", "ETHBTCUSDT", "EULUSDT", "EVAAUSDT", "FFUSDT",
        "FHEUSDT", "FIGHTUSDT", "HYPERUSDT", "ICNTUSDT", "IDOLUSDT",
        "JASMYUSDT", "KASUSDT", "KAVAUSDT", "LSKUSDT", "MARSCOINUSDT",
        "MNTUSDT", "MOVRUSDT", "NAORISUSDT", "PAXGUSDT", "PORTALUSDT",
        "POWERUSDT", "PUMPFUNUSDT", "RAYDIUMUSDT", "RLCUSDT", "SHIB1000USDT",
        "STONKUSDT", "TAIKOUSDT", "UAIUSDT", "USUALUSDT", "RUNEUSDT",
        "SIRENUSDT", "1000BONKUSDT", "ARKUSDT"
};

static inline uint64_t now_ms() {
    return std::chrono::duration_cast<std::chrono::milliseconds>(
            std::chrono::system_clock::now().time_since_epoch()).count();
}

OKXPublicWS::OKXPublicWS(net::io_context& ioc, ssl::context& ctx,
                         const std::vector<std::string>& symbols)
        : ioc_(ioc), ctx_(ctx), resolver_(net::make_strand(ioc)) {
    json_buffer_.resize(65536 + simdjson::SIMDJSON_PADDING);

    // Фильтруем символы через чёрный список
    std::vector<std::string> filtered_symbols;
    for (const auto& sym : symbols) {
        if (OKX_BLACKLIST.count(sym) > 0) {
            std::cout << "[OKXPubWS] Skipping " << sym << " (not available on OKX)\n";
        } else {
            filtered_symbols.push_back(sym);
        }
    }

    std::cout << "[OKXPubWS] Filtered symbols: " << filtered_symbols.size()
              << " (out of " << symbols.size() << " requested)\n";

    // Разбиваем на шарды
    for (size_t i = 0; i < filtered_symbols.size(); i += kOkxSymbolsPerShard) {
        auto shard = std::make_shared<Shard>();
        size_t end = std::min(i + kOkxSymbolsPerShard, filtered_symbols.size());
        shard->symbols.assign(filtered_symbols.begin() + i, filtered_symbols.begin() + end);

        shard->ping_timer = std::make_unique<net::steady_timer>(net::make_strand(ioc));
        shard->reconnect_timer = std::make_unique<net::steady_timer>(net::make_strand(ioc));
        shard->subscribe_timer = std::make_unique<net::steady_timer>(net::make_strand(ioc));

        shards_.push_back(shard);
    }
    std::cout << "[OKXPubWS] Created " << shards_.size() << " shards\n";
}

OKXPublicWS::~OKXPublicWS() {
    stop();
}

void OKXPublicWS::run(const std::string& host) {
    host_ = host;
    running_ = true;
    for (auto& shard : shards_) {
        connect_shard(shard);
    }
}

void OKXPublicWS::stop() {
    running_ = false;
    for (auto& shard : shards_) {
        if (!shard) continue;
        shard->ping_timer->cancel();
        shard->reconnect_timer->cancel();
        shard->subscribe_timer->cancel();
        if (shard->ws && shard->ws->is_open()) {
            beast::error_code ec;
            shard->ws->close(websocket::close_code::normal, ec);
        }
    }
}

std::string OKXPublicWS::to_inst_id(const std::string& sym) const {
    if (sym.size() > 4 && sym.substr(sym.size() - 4) == "USDT") {
        return sym.substr(0, sym.size() - 4) + "-USDT-SWAP";
    }
    return sym;
}

std::string OKXPublicWS::from_inst_id(const std::string& inst) const {
    auto pos = inst.find("-USDT-SWAP");
    if (pos != std::string::npos) {
        return inst.substr(0, pos) + "USDT";
    }
    return inst;
}

void OKXPublicWS::connect_shard(std::shared_ptr<Shard> shard) {
    if (!running_ || !shard) return;

    shard->reconnect_timer->cancel();
    const uint64_t my_gen = ++shard->gen;

    shard->ws = std::make_unique<websocket::stream<boost::asio::ssl::stream<beast::tcp_stream>>>(
            net::make_strand(ioc_), ctx_);

    websocket::stream_base::timeout t;
    t.handshake_timeout = std::chrono::seconds(30);
    t.idle_timeout      = std::chrono::seconds(600);
    t.keep_alive_pings  = false;
    shard->ws->set_option(t);
    beast::get_lowest_layer(*shard->ws).expires_never();

    // ═══ self объявляется ОДИН РАЗ здесь, до всех лямбд ═══
    auto self = shared_from_this();

    resolver_.async_resolve(host_, "8443",
                            [self, shard, my_gen](beast::error_code ec, const tcp::resolver::results_type& results) {
                                // GUARD 1: поколение устарело
                                if (shard->gen.load(std::memory_order_acquire) != my_gen) return;
                                // GUARD 2: остановлены или ws уничтожен
                                if (!self->running_ || !shard->ws) return;
                                if (ec) { self->schedule_reconnect(shard, "resolve_failed"); return; }

                                net::async_connect(shard->ws->next_layer().next_layer().socket(), results,
                                                   [self, shard, my_gen](beast::error_code ec, auto) {
                                                       if (shard->gen.load() != my_gen) return;
                                                       if (!self->running_ || !shard->ws) return;
                                                       if (ec) { self->schedule_reconnect(shard, "connect_failed"); return; }

                                                       SSL_set_tlsext_host_name(shard->ws->next_layer().native_handle(),
                                                                                self->host_.c_str());
                                                       shard->ws->next_layer().async_handshake(ssl::stream_base::client,
                                                                                               [self, shard, my_gen](beast::error_code ec) {
                                                                                                   if (shard->gen.load() != my_gen) return;
                                                                                                   if (!self->running_ || !shard->ws) return;
                                                                                                   if (ec) { self->schedule_reconnect(shard, "ssl_failed"); return; }

                                                                                                   shard->ws->async_handshake(self->host_, "/ws/v5/public",
                                                                                                                              [self, shard, my_gen](beast::error_code ec) {
                                                                                                                                  if (shard->gen.load() != my_gen) return;
                                                                                                                                  if (!self->running_ || !shard->ws) return;
                                                                                                                                  if (ec) { self->schedule_reconnect(shard, "handshake_failed"); return; }

                                                                                                                                  beast::get_lowest_layer(*shard->ws).expires_never();
                                                                                                                                  shard->reconnect_attempts = 0;
                                                                                                                                  shard->successful_reconnects++;
                                                                                                                                  shard->last_connect_time = now_ms();
                                                                                                                                  shard->last_data_ms.store(0, std::memory_order_relaxed);

                                                                                                                                  std::cout << "[OKXPubWS] Shard connected ("
                                                                                                                                            << shard->symbols.size() << " syms) | total="
                                                                                                                                            << shard->successful_reconnects << "\n";

                                                                                                                                  // ═══ async_read ЗДЕСЬ — после успешного handshake ═══
                                                                                                                                  const uint64_t read_gen = shard->gen.load();
                                                                                                                                  shard->ws->async_read(shard->buffer,
                                                                                                                                                        [self, shard, read_gen](beast::error_code ec, std::size_t bytes) {
                                                                                                                                                            if (shard->gen.load() != read_gen) return;
                                                                                                                                                            self->on_read(shard, ec, bytes);
                                                                                                                                                        });

                                                                                                                                  self->subscribe_next_batch(shard, 0);
                                                                                                                              });
                                                                                               });
                                                   });
                            });
}

void OKXPublicWS::subscribe_next_batch(std::shared_ptr<Shard> shard, size_t start_idx) {
    if (!running_ || !shard || !shard->ws) return;
    if (start_idx >= shard->symbols.size()) {
        std::cout << "[OKXPubWS] Shard fully subscribed (" << shard->symbols.size() << " syms)\n";
        send_ping(shard);
        return;
    }

    constexpr size_t kBatch = 30;
    size_t end = std::min(start_idx + kBatch, shard->symbols.size());

    std::ostringstream msg;
    msg << R"({"op":"subscribe","args":[)";
    for (size_t i = start_idx; i < end; ++i) {
        if (i > start_idx) msg << ",";
        msg << R"({"channel":"books5","instId":")"
            << to_inst_id(shard->symbols[i]) << R"("})";
    }
    msg << "]}";

    std::string msg_str = msg.str();

    // НОВОЕ: Логируем размер подписки
    if (start_idx == 0) {
        std::cout << "[OKXPubWS] Starting subscription for " << shard->symbols.size()
                  << " symbols in batches of " << kBatch << "\n";
    }

    shard->ws->text(true);
    shard->ws->async_write(net::buffer(msg_str),
                           [self = shared_from_this(), shard, end](beast::error_code ec, std::size_t bytes_written) {
                               if (ec || !self->running_) {
                                   std::cerr << "[OKXPubWS] Subscribe write error: " << ec.message() << "\n";
                                   return;
                               }
                               if (end < shard->symbols.size()) {
                                   shard->subscribe_timer->expires_after(std::chrono::milliseconds(100));
                                   shard->subscribe_timer->async_wait(
                                           [self, shard, end](beast::error_code ec2) {
                                               if (!ec2 && self->running_) self->subscribe_next_batch(shard, end);
                                           });
                               } else {
                                   self->send_ping(shard);
                               }
                           });
}

void OKXPublicWS::send_ping(std::shared_ptr<Shard> shard) {
    if (!running_ || !shard || !shard->ws) return;

    uint64_t now = now_ms();
    uint64_t last_data = shard->last_data_ms.load(std::memory_order_relaxed);

    // DEAD MAN'S SWITCH: если данных нет 15 секунд — принудительный реконнект
    if (last_data > 0 && (now - last_data) > 5000) {
        std::cerr << "[OKXPubWS] ⚠️ DATA STALL! No book updates for "
                  << (now - last_data) / 1000 << "s. Forcing reconnect.\n";
        schedule_reconnect(shard, "data_stall_15s");
        return;
    }

    shard->ws->async_ping({}, [self = shared_from_this(), shard](beast::error_code ec) {
        if (ec || !self->running_ || !shard->ws) {
            std::cerr << "[OKXPubWS] WS ping failed: " << ec.message() << "\n";
            return;
        }

        static std::atomic<uint64_t> ping_count{0};
        if (++ping_count % 3 == 0) {
            uint64_t last_data = shard->last_data_ms.load(std::memory_order_relaxed);
            uint64_t stall = (last_data > 0) ? (now_ms() - last_data) : 999999;
            std::cout << "[OKXPubWS] Heartbeat OK | Data age: " << stall << "ms\n";
        }

        shard->ping_timer->expires_after(std::chrono::seconds(20));
        shard->ping_timer->async_wait([self, shard](beast::error_code ec2) {
            if (!ec2 && self->running_) self->send_ping(shard);
        });
    });
}

void OKXPublicWS::on_read(std::shared_ptr<Shard> shard, beast::error_code ec, std::size_t bytes) {
    if (!running_ || !shard || !shard->ws) return;
    if (ec) {
        schedule_reconnect(shard, ec.message());
        return;
    }
    auto t0 = std::chrono::steady_clock::now();
    auto buffers = shard->buffer.data();
    if (buffers.size() > 0) {
        // 1. Парсим сообщение и вызываем callback (on_book_)
        process_message(static_cast<const char*>(buffers.data()), buffers.size(), shard);

        // 2. НОВОЕ: Мгновенно обрабатываем накопленные в очередях события
    }
    shard->buffer.consume(bytes);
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

        std::cerr << "[PERF-OKX-READ] engine=" << engine_.get()
                  << " rate=" << (c / 5.0)
                  << "/s avg=" << (c ? double(s) / c : 0.0)
                  << "us max=" << m << "us\n";
    }
    shard->ws->async_read(shard->buffer,
                          [self = shared_from_this(), shard](beast::error_code ec, std::size_t bytes) {
                              self->on_read(shard, ec, bytes);
                          });
}

void OKXPublicWS::schedule_reconnect(std::shared_ptr<Shard> shard, const std::string& reason) {
    if (!running_ || !shard) return;

    ++shard->gen;

    uint64_t now = now_ms();
    uint64_t uptime = (shard->last_connect_time > 0) ? (now - shard->last_connect_time) : 0;

    shard->reconnect_attempts++;
    shard->failed_reconnects++;
    shard->last_disconnect_time = now;
    int delay_sec = std::min(2 * (1 << (shard->reconnect_attempts - 1)), 30);

    std::cerr << "[OKXPubWS] Shard disconnect: " << reason
              << " | uptime=" << uptime << "ms"
              << " | attempt=" << shard->reconnect_attempts
              << " | reconnect in " << delay_sec << "s\n";

    if (shard->ws) {
        beast::error_code ec;
        if (shard->ws->is_open()) shard->ws->close(websocket::close_code::normal, ec);
        shard->ws.reset();
    }

    shard->reconnect_timer->cancel();   // ═══ отменяем висящий таймер
    shard->reconnect_timer->expires_after(std::chrono::seconds(delay_sec));
    shard->reconnect_timer->async_wait(
            [self = shared_from_this(), shard](beast::error_code ec) {
                if (!ec && self->running_) self->connect_shard(shard);
            });
}

void OKXPublicWS::process_message(const char* data, std::size_t size, std::shared_ptr<Shard> shard) {
    if (size == 4 && std::memcmp(data, "pong", 4) == 0) return;

    simdjson::dom::parser parser;
    const char* current = data;
    const char* end = data + size;

    while (current < end) {
        while (current < end && *current == ' ') current++;
        if (current >= end) break;

        const char* json_start = current;
        int brace_depth = 0;

        while (current < end) {
            if (*current == '{') brace_depth++;
            else if (*current == '}') {
                brace_depth--;
                if (brace_depth == 0) { current++; break; }
            }
            current++;
        }

        std::size_t json_size = current - json_start;
        if (json_size == 0) break;

        simdjson::dom::element doc;
        if (parser.parse(json_start, json_size, json_size).get(doc) != simdjson::SUCCESS) continue;

        std::string_view event;
        if (doc["event"].get_string().get(event) == simdjson::SUCCESS) {
            if (event == "error") {
                std::string_view code, msg;
                (void)doc["code"].get_string().get(code);
                (void)doc["msg"].get_string().get(msg);
                std::cerr << "[OKXPubWS] ERROR: " << code << " " << msg << "\n";
            }
            continue;
        }

        std::string_view channel, inst_id;
        if (doc["arg"]["channel"].get_string().get(channel) != simdjson::SUCCESS) continue;
        if (doc["arg"]["instId"].get_string().get(inst_id) != simdjson::SUCCESS) continue;

        // ИЗМЕНЕНО: слушаем books5
        if (channel != "books5") continue;

        std::string symbol = from_inst_id(std::string(inst_id));

        simdjson::dom::array data_arr;
        if (doc["data"].get_array().get(data_arr) != simdjson::SUCCESS) continue;

        for (auto item : data_arr) {
            simdjson::dom::array bids, asks;
            if (item["bids"].get_array().get(bids) != simdjson::SUCCESS) continue;
            if (item["asks"].get_array().get(asks) != simdjson::SUCCESS) continue;

            if (bids.size() == 0 || asks.size() == 0) continue;

            // В books5 каждый уровень - это массив: [price, size, liquidated_orders, num_orders]
            // Нам нужен только индекс 0 (лучшая цена)
            simdjson::dom::array best_bid, best_ask;
            if (bids.at(0).get_array().get(best_bid) != simdjson::SUCCESS) continue;
            if (asks.at(0).get_array().get(best_ask) != simdjson::SUCCESS) continue;

            std::string_view bid_px_s, bid_sz_s, ask_px_s, ask_sz_s;

            // best_bid[0] = цена, best_bid[1] = размер
            if (best_bid.at(0).get_string().get(bid_px_s) != simdjson::SUCCESS) continue;
            if (best_bid.at(1).get_string().get(bid_sz_s) != simdjson::SUCCESS) continue;
            if (best_ask.at(0).get_string().get(ask_px_s) != simdjson::SUCCESS) continue;
            if (best_ask.at(1).get_string().get(ask_sz_s) != simdjson::SUCCESS) continue;

            double bid = std::strtod(bid_px_s.data(), nullptr);
            double bid_sz = std::strtod(bid_sz_s.data(), nullptr);
            double ask = std::strtod(ask_px_s.data(), nullptr);
            double ask_sz = std::strtod(ask_sz_s.data(), nullptr);

            if (bid <= 0.0 || ask <= 0.0) continue;

            uint64_t ts_local = now_ms();
            if (on_book_) on_book_(symbol, bid, ask, bid_sz, ask_sz, ts_local);

            // Обновляем "пульс" данных
            shard->last_data_ms.store(ts_local, std::memory_order_relaxed);
        }
    }
}

bool OKXPublicWS::load_instruments_from_api() {
    CURL* curl = curl_easy_init();
    if (!curl) {
        std::cerr << "[OKXPubWS] Failed to init curl\n";
        return false;
    }

    std::string response;
    // Резервируем память заранее, чтобы избежать reallocation (перевыделения) внутри callback
    response.reserve(2 * 1024 * 1024); // 2 МБ с запасом

    curl_easy_setopt(curl, CURLOPT_URL, "https://www.okx.com/api/v5/public/instruments?instType=SWAP");
    curl_easy_setopt(curl, CURLOPT_WRITEFUNCTION,
                     [](char* ptr, size_t size, size_t nmemb, void* userdata) -> size_t {
                         std::string* str = static_cast<std::string*>(userdata);
                         str->append(ptr, size * nmemb);
                         return size * nmemb;
                     });
    curl_easy_setopt(curl, CURLOPT_WRITEDATA, &response);
    curl_easy_setopt(curl, CURLOPT_TIMEOUT, 15L);
    curl_easy_setopt(curl, CURLOPT_USERAGENT, "wsbybit-bot/1.0");

    CURLcode res = curl_easy_perform(curl);
    curl_easy_cleanup(curl);

    if (res != CURLE_OK) {
        std::cerr << "[OKXPubWS] Curl error: " << curl_easy_strerror(res) << "\n";
        return false;
    }

    if (response.empty()) {
        std::cerr << "[OKXPubWS] Empty response from OKX API\n";
        return false;
    }

    // ═══ САМЫЙ БЕЗОПАСНЫЙ СПОСОБ ДЛЯ SIMDJSON НА MACOS ═══
    // 1. Копируем в vector (гарантирует непрерывную и выравниваемую память)
    std::vector<char> buffer(response.begin(), response.end());

    // 2. Добавляем нули для паддинга (строгое требование simdjson)
    buffer.resize(buffer.size() + simdjson::SIMDJSON_PADDING, '\0');

    simdjson::dom::parser parser;
    simdjson::dom::element doc;

    // 3. Парсим с явным указанием размера ПОЛЕЗНЫХ данных (без учета паддинга)
    size_t valid_size = buffer.size() - simdjson::SIMDJSON_PADDING;
    auto error = parser.parse(buffer.data(), valid_size, valid_size).get(doc);

    if (error != simdjson::SUCCESS) {
        std::cerr << "[OKXPubWS] JSON parse error: " << simdjson::error_message(error) << "\n";
        return false;
    }
    // ═══════════════════════════════════════════════════════

    simdjson::dom::array data;
    if (doc["data"].get_array().get(data) != simdjson::SUCCESS) {
        std::cerr << "[OKXPubWS] No 'data' array in OKX response\n";
        return false;
    }

    for (auto item : data) {
        std::string_view inst_id;
        if (item["instId"].get_string().get(inst_id) == simdjson::SUCCESS) {
            valid_instruments_.insert(std::string(inst_id));
        }
    }

    std::cout << "[OKXPubWS] Loaded " << valid_instruments_.size() << " valid instruments from OKX API\n";
    return true;
}

void OKXPublicWS::set_sharded_engine(std::shared_ptr<ShardedSignalEngine> engine) {
    sharded_engine_ = engine;
}