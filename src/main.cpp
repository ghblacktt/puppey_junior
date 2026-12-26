#include "bybit/bybit_ws.h"
#include "bybit/bybit_api_client.h"
#include "paper_exchange.h"
#include "mm_symbol_registry.h"
#include "screener.h"
#include "scanner_client.h"
#include "slow_loop_supervisor.h"
#include "cross_venue_signal.h"
#include "bitunix/bitunix_api_client.h"
#include "bitunix/bitunix_private_ws.h"
#include "bitunix/bitunix_public_ws.h"
#include "binance/binance_public_ws.h"
#include "bingx/bingx_public_ws.h"
#include "bingx/bingx_api_client.h"
#include "bingx/bingx_private_ws.h"
#include "htx/htx_api_client.h"
#include "htx/htx_public_ws.h"
#include "arb_logger.h"
#include <boost/asio.hpp>
#include <boost/asio/ssl.hpp>
#include "util/console.h"
#include "util/env.h"
#include "util/dotenv.h"
#include "arb_paper_executor.h"
#include "okx/okx_public_ws.h"
#include "okx/okx_ws_client.h"
#include "okx/okx_api_client.h"
#include <atomic>
#include <chrono>
#include <csignal>
#include <fstream>
#include <iomanip>
#include <iostream>
#include <memory>
#include <set>
#include <streambuf>
#include <string>
#include <sys/stat.h>
#include <thread>
#include <ctime>
#include <algorithm>
#include <array>
#include <cstdio>
#include <unordered_set>
#include <execinfo.h>
#include <unistd.h>
#include "shared_state.h"
#include "live_order_router.h"

namespace net = boost::asio;
namespace ssl = net::ssl;
using namespace std::chrono_literals;
using arb::IExchange;
using arb::PaperExchange;
using arb::ExchangeExecution;

static constexpr bool DEBUG_MM = false;    // false в проде
static constexpr bool DEBUG_WS = false;    // WS-stats, on_resolve

static constexpr bool kEnableBitunixFollower = true;

static std::string curl_get(const std::string& url, int timeout_sec = 15) {
    std::string cmd = "curl -sS -L --compressed --max-time "
                      + std::to_string(timeout_sec) + " '" + url + "' 2>/dev/null";
    FILE* pipe = popen(cmd.c_str(), "r");
    if (!pipe) return "";
    std::array<char, 8192> buf;
    std::string out;
    while (fgets(buf.data(), buf.size(), pipe) != nullptr) out += buf.data();
    pclose(pipe);
    return out;
}

// ═══ Event Loop Lag Monitor ═══
// Показывает, насколько io_context поток отстаёт от реального времени
class IoCLagMonitor {
public:
    IoCLagMonitor(net::io_context& ioc, const std::string& name)
            : timer_(ioc), name_(name) {
        probe();
    }

private:
    void probe() {
        auto expected = std::chrono::steady_clock::now();
        timer_.expires_after(std::chrono::milliseconds(1));
        timer_.async_wait([this, expected](beast::error_code ec) {
            if (ec) return;

            auto actual = std::chrono::steady_clock::now();
            auto lag_ms = std::chrono::duration_cast<std::chrono::milliseconds>(
                    actual - expected
            ).count();

            probe();
        });
    }

    net::steady_timer timer_;
    std::string name_;
};

static std::vector<std::string> fetch_binance_overlap(
        const std::vector<std::string>& candidates) {
    std::vector<std::string> out;
    std::cout << "[MAIN] fetching Binance exchangeInfo...\n";
    std::string resp = curl_get("https://fapi.binance.com/fapi/v1/exchangeInfo", 15);
    if (resp.empty()) {
        std::cerr << "[MAIN] Binance exchangeInfo: empty\n";
        return out;
    }
    simdjson::dom::parser parser;
    auto r = parser.parse(resp);
    if (r.error()) {
        std::cerr << "[MAIN] Binance exchangeInfo: parse error\n";
        return out;
    }
    simdjson::dom::array arr;
    if (r.value()["symbols"].get_array().get(arr) != simdjson::SUCCESS) {
        std::cerr << "[MAIN] Binance exchangeInfo: no symbols array\n";
        return out;
    }
    std::unordered_set<std::string> bnset;
    bnset.reserve(500);
    for (auto item : arr) {
        std::string_view sym, ct, qa, st;
        if (item["symbol"].get_string().get(sym) != simdjson::SUCCESS) continue;
        if (item["contractType"].get_string().get(ct) != simdjson::SUCCESS) continue;
        if (item["quoteAsset"].get_string().get(qa) != simdjson::SUCCESS) continue;
        if (item["status"].get_string().get(st) != simdjson::SUCCESS) continue;
        if (ct != "PERPETUAL" || qa != "USDT" || st != "TRADING") continue;
        bnset.emplace(sym);
    }
    std::cout << "[MAIN] Binance: " << bnset.size() << " PERPETUAL USDT trading\n";
    for (const auto& s : candidates) {
        if (bnset.count(s)) out.push_back(s);
    }
    std::cout << "[MAIN] Binance overlap: " << out.size()
              << " of " << candidates.size() << "\n";
    return out;
}

// ═══ NEW: полный список Binance perpetuals (не только overlap) ═══
static std::vector<std::string> fetch_binance_perpetuals() {
    std::vector<std::string> out;
    std::string resp = curl_get("https://fapi.binance.com/fapi/v1/exchangeInfo", 15);
    if (resp.empty()) return out;

    simdjson::dom::parser parser;
    auto r = parser.parse(resp);
    if (r.error()) return out;

    simdjson::dom::array arr;
    if (r.value()["symbols"].get_array().get(arr) != simdjson::SUCCESS) return out;

    for (auto item : arr) {
        std::string_view sym, ct, qa, st;
        if (item["symbol"].get_string().get(sym) != simdjson::SUCCESS) continue;
        if (item["contractType"].get_string().get(ct) != simdjson::SUCCESS) continue;
        if (item["quoteAsset"].get_string().get(qa) != simdjson::SUCCESS) continue;
        if (item["status"].get_string().get(st) != simdjson::SUCCESS) continue;
        if (ct != "PERPETUAL" || qa != "USDT" || st != "TRADING") continue;
        out.emplace_back(sym);
    }
    std::cout << "[MAIN] Binance perpetuals: " << out.size() << "\n";
    return out;
}

// ============================================================
// Tee-буфер (без изменений)
// ============================================================
class TeeBuf : public std::streambuf {
public:
    TeeBuf(std::streambuf* a, std::streambuf* b) : a_(a), b_(b) {}
protected:
    int overflow(int c) override {
        if (c == traits_type::eof()) return traits_type::not_eof(c);
        if (a_->sputc((char)c) == traits_type::eof()) return traits_type::eof();
        if (b_->sputc((char)c) == traits_type::eof()) return traits_type::eof();
        if ((char)c == '\n') { a_->pubsync(); b_->pubsync(); }
        return c;
    }
    std::streamsize xsputn(const char* s, std::streamsize n) override {
        a_->sputn(s, n); b_->sputn(s, n);
        if (std::memchr(s, '\n', (size_t)n)) { a_->pubsync(); b_->pubsync(); }
        return n;
    }
    int sync() override { a_->pubsync(); b_->pubsync(); return 0; }
private:
    std::streambuf* a_;
    std::streambuf* b_;
};

static std::atomic<bool> g_stop{false};
static void on_signal(int) { g_stop = true; }

template <class IoCtx>
static void run_ioc_until_stopped(IoCtx& ioc, const char* tag) {
    while (true) {
        try {
            ioc.run();
            break;   // нормальный выход (все work_guard сняты)
        }
        catch (const std::exception& e) {
            std::cerr << "[" << tag << "-IOC] std::exception: " << e.what() << "\n";
            ioc.restart();
        }
        catch (...) {
            std::cerr << "[" << tag << "-IOC] unknown exception\n";
            ioc.restart();
        }
    }
    std::cout << "[" << tag << "-IOC] stopped\n";
}

int main(int argc, char** argv) {
    load_dotenv();
    signal(SIGINT,  on_signal);
    signal(SIGTERM, on_signal);
    signal(SIGPIPE, SIG_IGN);   // чтобы запись в закрытый сокет не убивала процесс
    signal(SIGSEGV, [](int sig) {
        std::cerr << "\n[SIGSEGV] caught\n";
        void* array[20];
        size_t size = backtrace(array, 20);
        backtrace_symbols_fd(array, size, 2);
        _exit(139);
    });

    std::string BybitKey, BybitSecret, BitunixKey, BitunixSecret, ConnStr;
    std::string OKXApiKey, OKXSecret, OKXPassphrase;
    try {
        BybitKey      = env_required("BYBIT_API_KEY");
        BybitSecret   = env_required("BYBIT_API_SECRET");
        BitunixKey    = env_required("BITUNIX_API_KEY");
        BitunixSecret = env_required("BITUNIX_API_SECRET");
        ConnStr       = env_required("PG_CONN_STR");

        // OKX — обязательны для private WS и REST
        OKXApiKey    = env_required("OKX_API_KEY");
        OKXSecret    = env_required("OKX_API_SECRET");
        OKXPassphrase = env_required("OKX_PASSPHRASE");

        std::cout << "[MAIN] PG_CONN_STR is: '" << ConnStr << "'\n";
    } catch (const std::exception& e) {
        std::cerr << "[MAIN] config error: " << e.what() << "\n";
        return EXIT_FAILURE;
    }

    ::mkdir("data", 0755);
    ::mkdir("logs", 0755);

    static std::ofstream log_file("logs/mm.log", std::ios::app);
    if (!log_file.is_open()) {
        std::cerr << "[MAIN] cannot open logs/mm.log\n";
        return EXIT_FAILURE;
    }
    static TeeBuf tee_out(std::cout.rdbuf(), log_file.rdbuf());
    static TeeBuf tee_err(std::cerr.rdbuf(), log_file.rdbuf());
    std::cout.rdbuf(&tee_out);
    std::cerr.rdbuf(&tee_err);

    auto t0 = std::chrono::system_clock::to_time_t(std::chrono::system_clock::now());
    std::cout << "\n" << clr::bold << clr::cyan
              << "╔══════════════════════════════════════════════════════════╗\n"
              << "║  " << clr::bright_cyan << "HFT MM Bot"
              << std::string(50, ' ') << clr::cyan << "║\n"
              << "╚══════════════════════════════════════════════════════════╝\n"
              << clr::reset;
    std::cout << clr::gray << "  start: " << std::ctime(&t0) << clr::reset;
    std::cout << clr::bold << "  MODE: " << clr::yellow << "PAPER"
              << clr::reset << clr::dim << " (mainnet data + local sim)" << clr::reset << "\n";
    std::cout << "  " << clr::cyan << "Executor:" << clr::reset << " Bybit public WS\n";
    std::cout << "  " << clr::cyan << "Signal:  " << clr::reset << "Bybit flow (cross-venue: off)\n";
    std::cout << "  " << clr::cyan << "Telemetry:" << clr::reset << " Bybit + Binance + Bitunix\n\n";

    // ═══════════════════════════════════════════════════════════
    // 1) REST API — Bybit mainnet + PaperExchange
    // ═══════════════════════════════════════════════════════════
    auto api = std::make_shared<BybitApiClient>(BybitKey, BybitSecret,
            /*use_testnet=*/false);    if (!api->is_connected()) {

        std::cerr << "[MAIN] API not connected\n";
        return EXIT_FAILURE;
    }

    PaperExchange::Config cfg;
    cfg.initial_balance_usd = 10000.0;
    cfg.maker_fee_bps       = 2.0;
    cfg.taker_fee_bps       = 5.5;
    cfg.taker_slippage_bps  = 3.0;
    cfg.touch_fill_volume_usd = 50.0;
    cfg.max_position_usd    = 200.0;
    cfg.latency_ms_min      = 30;
    cfg.latency_ms_max      = 70;

    net::io_context exec_ioc;
    net::io_context bybit_ioc;
    auto bybit_work = net::make_work_guard(bybit_ioc);
    std::thread bybit_thread([&bybit_ioc]() {
        run_ioc_until_stopped(bybit_ioc, "BYBIT");
    });
    net::io_context pos_ioc;
    auto pos_work = net::make_work_guard(pos_ioc);
    std::thread pos_thread([&pos_ioc]() {
        run_ioc_until_stopped(pos_ioc, "POS");
    });
    net::io_context bingx_ioc;
    auto bingx_work = net::make_work_guard(bingx_ioc);
    std::thread bingx_thread([&bingx_ioc]() {
        auto guard = net::make_work_guard(bingx_ioc);
        run_ioc_until_stopped(bingx_ioc, "BINGX");
    });

    net::io_context htx_ioc;
    auto htx_work = net::make_work_guard(htx_ioc);
    std::thread htx_thread([&htx_ioc]() {
        auto guard = net::make_work_guard(htx_ioc);
        run_ioc_until_stopped(htx_ioc, "HTX");
    });

    auto paper = std::make_unique<PaperExchange>(*api, exec_ioc, cfg);
    PaperExchange* paper_ptr = paper.get();

    std::string run_tag;
    {
        auto now = std::chrono::system_clock::now();
        auto t = std::chrono::system_clock::to_time_t(now);
        char buf[32];
        std::strftime(buf, sizeof(buf), "%Y%m%d_%H%M%S", std::localtime(&t));
        run_tag = buf;
    }
    paper_ptr->set_run_tag(run_tag);
    std::cout << "[MAIN] run_tag: " << run_tag << "\n";

    // ═══════════════════════════════════════════════════════════
    // 2) Registry
    // ═══════════════════════════════════════════════════════════
    auto registry = MmSymbolRegistry::create(ConnStr);
    registry->snapshot_config("run_tag=" + run_tag);

    std::unique_ptr<IExchange> exchange = std::move(paper);
    std::cout << "[MAIN] PaperExchange: balance=$" << cfg.initial_balance_usd << "\n";

    try {
        pqxx::connection conn(ConnStr);
        pqxx::work txn(conn);
        txn.exec(
                "INSERT INTO mm_runs (run_tag, note) VALUES ($1, $2) "
                "ON CONFLICT (run_tag) DO NOTHING",
                pqxx::params{run_tag, "paper run, momentum 200ms + bitunix follower"});
        txn.commit();
    } catch (const std::exception& e) {
        std::cerr << "[MAIN] run registration error: " << e.what() << "\n";
    }

    // ═══════════════════════════════════════════════════════════
    // 3) Executor symbols (Bybit)
    // ═══════════════════════════════════════════════════════════
    static const std::set<std::string> kStableBases = {
            "USDC", "USDT", "DAI", "TUSD", "USDP", "PYUSD",
            "FDUSD", "USDE", "USD1", "RLUSD", "USDD", "USDB",
            "BUSD", "GUSD", "FRAX", "LUSD"
    };
    auto is_stable_base = [](const std::string& sym) -> bool {
        if (sym.size() < 4) return false;
        return kStableBases.count(sym.substr(0, sym.size() - 4)) > 0;
    };

    constexpr int kTopNSymbols = 500;
    auto liquid_syms = api->get_top_liquid_symbols(kTopNSymbols);
    auto all_tickers = api->get_all_tickers_linear();

    // ═══ Strict whitelist mode ═══
    std::vector<std::string> exec_symbols;
    exec_symbols.reserve(64);

    for (const auto& sym : registry->enabled_symbols()) {
        if (!registry->is_whitelisted(sym)) continue;   // safety
        if (is_stable_base(sym)) continue;

        auto tit = all_tickers.find(sym);
        if (tit == all_tickers.end() || tit->second.last_price <= 0.0) {
            std::cerr << "[MAIN] whitelist " << sym
                      << " — no ticker, skip\n";
            continue;
        }

        auto inst = api->get_instrument_info(sym, "linear");
        if (inst.step_size <= 0.0) {
            std::cerr << "[MAIN] whitelist " << sym
                      << " — no instrument info, skip\n";
            continue;
        }
        double step_value = inst.step_size * tit->second.last_price;
        if (step_value > 15.0 || inst.min_order_amt > 10.0) {
            std::cerr << "[MAIN] whitelist " << sym
                      << " — step_value too big, skip\n";
            continue;
        }

        exec_symbols.push_back(sym);
    }

    std::cout << "[MAIN] Whitelist mode: " << exec_symbols.size()
              << " / " << registry->enabled_symbols().size()
              << " enabled symbols\n";
    for (const auto& s : exec_symbols) {
        auto cfg = registry->get(s);
        std::cout << "  ✓ " << s
                  << " qty=$" << (cfg.qty_usd > 0 ? cfg.qty_usd : 0)
                  << " max_pos=$" << (cfg.max_position_usd > 0 ? cfg.max_position_usd : 0)
                  << " hold=" << cfg.max_hold_sec << "s"
                  << " (" << cfg.note << ")\n";
    }


//    if (exec_symbols.empty()) {
//        std::cerr << "[MAIN] FATAL: no whitelisted symbols\n";
//        return EXIT_FAILURE;
//    }

    std::cout << "[MAIN] Executor trading " << exec_symbols.size()
              << " symbols (from " << liquid_syms.size() << " liquid)\n";

    // ═══════════════════════════════════════════════════════════
    // 4) Bitunix: REST + private WS + public WS
    //    ВАЖНО: bitunix_symbols и signal_engine — в main-scope,
    //    чтобы пробросить их в BybitWSClient ниже.
    // ═══════════════════════════════════════════════════════════
//    std::unique_ptr<BitunixApiClient> bitunix_api;
//    std::shared_ptr<BitunixPrivateWS> bitunix_priv_ws;
//    std::shared_ptr<BitunixPublicWS>  bitunix_pub_ws;
//    net::io_context bitunix_priv_ioc;
//    net::io_context bitunix_pub_ioc;
//    auto bitunix_lag_monitor = std::make_unique<IoCLagMonitor>(bitunix_pub_ioc, "BITUNIX-PUB");
//    std::thread bitunix_priv_thread;
//    std::thread bitunix_pub_thread;
//    ssl::context bitunix_pub_ssl(ssl::context::tlsv12_client);
    // signal_engine создаём ДО любых WS, чтобы можно было безопасно
    // захватывать в лямбды по значению shared_ptr.
    CrossVenueSignalEngine::Config sig_cfg;
// ... existing weights ...
    sig_cfg.ll_cusum_k_bps         = 0.3;
    sig_cfg.ll_cusum_h_bps         = 3.0;
    sig_cfg.ll_composite_threshold = 1.5;
    sig_cfg.ll_bucket_ms           = 100;
    sig_cfg.ll_cooldown_ms         = 200;
    sig_cfg.ll_micro_weight        = 0.5;
    sig_cfg.ll_ofi_weight          = 0.3;
    sig_cfg.ll_flow_weight         = 0.2;
    sig_cfg.ll_min_final_move_bps  = 10.0;
    sig_cfg.arb_min_net_edge_bps = 5;
    // ═══════════════════════════════════════════════════════════
    // 1. Создаем конфиг Executor'а ДО его использования
    // ═══════════════════════════════════════════════════════════
    ArbPaperExecutor::Config paper_exec_cfg;
    paper_exec_cfg.paper.execution_latency_ms = 70;
    paper_exec_cfg.fee_bps              = 22.0;
    paper_exec_cfg.dir_fee_bps          = 12.0;
    paper_exec_cfg.paper.dir_entry_latency_ms = 180.0;
    paper_exec_cfg.dir_exit_timeout_ms  = 2500.0;
    paper_exec_cfg.dir_min_net_move_bps = 10.0;
    paper_exec_cfg.dir_tp_markout_bps   = 20.0;
    paper_exec_cfg.dir_trail_gap_bps    = 10.0;
    paper_exec_cfg.dir_max_hold_ms      = 3000.0;

// ═══ Dynamic sizing ═══
    paper_exec_cfg.dir_max_order_usd    = 200.0;
    paper_exec_cfg.dir_min_order_usd    = 10.0;     // paper: low floor
    paper_exec_cfg.dir_top_liq_safety   = 0.30;
    paper_exec_cfg.dir_min_top_liq_usd  = 120.0;    // было 300, стало 100

// ═══ Pre-entry checks ═══
    paper_exec_cfg.dir_min_lag_ratio        = 0.10;
    paper_exec_cfg.dir_min_lag_bps          = 3.0;
    paper_exec_cfg.dir_leader_revert_bps    = 50.0;

// ═══ Auto-blacklist / global kill ═══
    paper_exec_cfg.dir_auto_blacklist_n       = 5;
    paper_exec_cfg.dir_auto_blacklist_net_bps = -15.0;
    paper_exec_cfg.dir_global_kill_bps        = -50.0;
    paper_exec_cfg.dir_global_kill_window_ms  = 300'000;
    paper_exec_cfg.dir_global_kill_pause_ms   = 900'000;
    paper_exec_cfg.mm_symbols = {"BTCUSDT", "ETHUSDT", "SOLUSDT", "WLFIUSDT"};
    // ═══════════════════════════════════════════════════════════
    // 2. Создаем шардированный движок
    // ═══════════════════════════════════════════════════════════
    ShardedSignalEngine::Config sharded_cfg;
    sharded_cfg.num_shards = 4;
    sharded_cfg.engine_cfg = sig_cfg;
    auto sharded_engine = std::make_shared<ShardedSignalEngine>(sharded_cfg);

    // ═══════════════════════════════════════════════════════════
    // 3. Создаем Executor
    // ═══════════════════════════════════════════════════════════
    auto arb_paper_exec = std::make_shared<ArbPaperExecutor>(exec_ioc, ConnStr, paper_exec_cfg);

    // ═══════════════════════════════════════════════════════════
    // 4. !!! САМОЕ ВАЖНОЕ: СВЯЗЫВАЕМ ИХ НЕМЕДЛЕННО !!!
    // ═══════════════════════════════════════════════════════════
    arb_paper_exec->set_sharded_engine(sharded_engine);
    std::cout << "[MAIN] SUCCESS: Linked ShardedEngine to ArbPaperExecutor\n";
    auto live_router = std::make_shared<arb::LiveOrderRouter>(exec_ioc, paper_exec_cfg);
    live_router->set_on_update([](const arb::OrderUpdate& u) {
        std::cout << "[LIVE-ORDER] " << u.venue << " " << u.symbol
                  << " cid=" << u.client_order_id
                  << " status=" << static_cast<int>(u.status)
                  << " filled=" << u.cum_fill_qty << "/" << u.order_qty
                  << " avg=" << u.avg_fill_px;
        if (!u.reject_reason.empty()) std::cout << " reject=" << u.reject_reason;
        std::cout << "\n";
    });

    ssl::context bybit_priv_ssl(ssl::context::tlsv12_client);
    bybit_priv_ssl.set_default_verify_paths();
    net::io_context bybit_priv_ioc;
    auto bybit_priv_work = net::make_work_guard(bybit_priv_ioc);

    auto bybit_priv_ws = std::make_shared<BybitPrivateWSClient>(
            bybit_priv_ioc, bybit_priv_ssl, BybitKey, BybitSecret,
            // position callback
            [](const std::string& sym, const std::string& side,
               double sz, double avg, double pnl) {
                std::cout << "[BYBIT-POS] " << sym << " " << side
                          << " sz=" << sz << " avg=" << avg << " upnl=" << pnl << "\n";
            },
            // execution callback
            [live_router](const std::string& sym, const std::string& oid,
                          const std::string& link, const std::string& side,
                          const std::string& exec_id, double px, double qty,
                          double fee, const std::string& exec_type,
                          bool is_maker, uint64_t exec_time) {
                live_router->on_bybit_ws_execution(sym, oid, link, side,
                                                   exec_id, px, qty, fee,
                                                   exec_type, is_maker, exec_time);
            },
            // order callback
            [live_router](const std::string& sym, const std::string& oid,
                          const std::string& link, const std::string& side,
                          const std::string& status, double qty, double cum, double avg) {
                live_router->on_bybit_ws_order(sym, oid, link, side, status, qty, cum, avg);
            },
            // subscribe callback
            []() { std::cout << "[BYBIT-PRIV] subscribed order/execution/position\n"; });

    bybit_priv_ws->run("stream.bybit.com");
    std::thread bybit_priv_thread([&bybit_priv_ioc]() {
        run_ioc_until_stopped(bybit_priv_ioc, "BYBIT-PRIV");
    });
    std::cout << "[MAIN] Bybit private WS started\n";
    ssl::context bybit_trade_ssl(ssl::context::tlsv12_client);
    bybit_trade_ssl.set_default_verify_paths();
    net::io_context bybit_trade_ioc;
    auto bybit_trade_work = net::make_work_guard(bybit_trade_ioc);

    auto bybit_trade_ws = std::make_shared<BybitTradeWSClient>(
            bybit_trade_ioc, bybit_trade_ssl, *api,
            // ack callback
            [live_router](const BybitTradeWSClient::Ack& a) {
                live_router->on_bybit_trade_ack(a.req_id, a.ret_code, a.ret_msg,
                                                a.order_id, a.order_link_id);
            });

    bybit_trade_ws->run("stream.bybit.com");
    std::thread bybit_trade_thread([&bybit_trade_ioc]() {
        run_ioc_until_stopped(bybit_trade_ioc, "BYBIT-TRADE");
    });
    std::cout << "[MAIN] Bybit trade WS started\n";
    live_router->attach_bybit(bybit_priv_ws, bybit_trade_ws, api);

    bool live_mode = (argc > 1 && std::string(argv[1]) == "--live");

    if (live_mode) {
        bybit_priv_ws->run("stream.bybit.com");
        bybit_trade_ws->run("stream.bybit.com");
        // + threads
        live_router->attach_bybit(bybit_priv_ws, bybit_trade_ws, api);
        // + live executor (следующий шаг)
    }
    // ═══════════════════════════════════════════════════════════
    // 5. Настраиваем колбэк (ТЕПЕРЬ sharded_engine_ ТОЧНО НЕ NULL)
    // ═══════════════════════════════════════════════════════════
    sharded_engine->set_leader_move_callback(
            [arb_paper_exec, &exec_ioc](const std::string& symbol, int source_venue,
                                        double move_bps, double oracle_bid,
                                        double oracle_ask, uint64_t detected_ms) {
                net::post(exec_ioc, [arb_paper_exec, symbol, source_venue, move_bps,
                        oracle_bid, oracle_ask, detected_ms] {
                    arb_paper_exec->on_leader_move(symbol, source_venue, move_bps,
                                                   oracle_bid, oracle_ask, detected_ms);
                });
            });

    std::cout << "[MAIN] LeaderMoveCallback → ArbPaperExecutor directional\n";

    // ═══════════════════════════════════════════════════════════
    // 6. Запускаем Executor (таймер tick)
    // ═══════════════════════════════════════════════════════════
    arb_paper_exec->start();

    std::cout << "[MAIN] ShardedSignalEngine created successfully\n";
    // Пересечение Bybit × Bitunix — заполняется ниже, но объявлено здесь.
    std::vector<std::string> bitunix_symbols;

    // ═══════════════════════════════════════════════════════════
    // Unified arb universe — символы на 2+ биржах
    // Строим ДО любых WS: signal_engine->set_symbols должен быть вызван
    // до первого on_*_book, иначе все события дропаются (символ не в map).
    // ═══════════════════════════════════════════════════════════
    std::vector<std::string> arb_universe;

    // ArbLogger — до signal_engine->set_arb_logger
    auto arb_logger = std::make_shared<ArbLogger>(exec_ioc, ConnStr);

    // ═══ Paper Executor — симулирует fills с realistic latency ═══

// Wire: ArbLogger → PaperExecutor
    arb_logger->set_record_callback(
            [arb_paper_exec, &exec_ioc](const ArbLogger::Opportunity& opp) {
                net::post(exec_ioc, [arb_paper_exec, opp] {
                    arb_paper_exec->on_opportunity(opp);
                });
            });

    std::cout << "[MAIN] Paper Executor started (latency="
              << paper_exec_cfg.paper.execution_latency_ms << "ms)\n";
    sharded_engine->set_arb_logger(arb_logger.get());
    arb_logger->start();

//    bitunix_api = std::make_unique<BitunixApiClient>(BitunixKey, BitunixSecret);
//// ═══ Bitunix не зависит от exec_symbols (которые пусты без MM) ═══
//// Используем все liquid symbols Bybit как candidate list
//    std::vector<std::string> bitunix_candidates;
//    if (!exec_symbols.empty()) {
//        bitunix_candidates = exec_symbols;
//    } else {
//        // MM off — берём top-400 Bybit как кандидатов
//        bitunix_candidates = api->get_top_liquid_symbols(400);
//        std::cout << "[MAIN] Bitunix candidates (fallback from top-400): "
//                  << bitunix_candidates.size() << "\n";
//    }
//
//    auto fut = std::async(std::launch::async, [&]() {
//        return bitunix_api->get_available_symbols(bitunix_candidates);
//    });
//    if (fut.wait_for(std::chrono::seconds(15)) == std::future_status::ready) {
//        bitunix_symbols = fut.get();
//    } else {
//        std::cerr << "[MAIN] Bitunix tickers timeout (15s)\n";
//    }

    // ── FALLBACK: если REST throttled / timeout — используем exec_symbols ──
//    if (bitunix_symbols.empty() && !bitunix_candidates.empty()) {
//        std::cerr << "[MAIN] Bitunix REST failed — FALLBACK to bitunix_candidates ("
//                  << bitunix_candidates.size() << " symbols)\n";
//        bitunix_symbols = bitunix_candidates;
//    }

    std::cout << "[MAIN] Bitunix overlap: " << bitunix_symbols.size()
              << " of " << exec_symbols.size() << " executor symbols\n";
    for (size_t i = 0; i < bitunix_symbols.size(); ++i) {
        std::cout << "  [BNX] " << (i + 1) << ". " << bitunix_symbols[i] << "\n";
    }

    // ═══════════════════════════════════════════════════════════
    // 5) BybitWSClient (Executor)
    // ═══════════════════════════════════════════════════════════
    ssl::context exec_ssl_ctx(ssl::context::tlsv12_client);
//    ssl::context bitunix_priv_ssl(ssl::context::tlsv12_client);
//    bitunix_priv_ssl.set_default_verify_paths();
//    bitunix_priv_ws = std::make_shared<BitunixPrivateWS>(
//            bitunix_priv_ioc, bitunix_priv_ssl,
//            BitunixKey, BitunixSecret,
//            [](const std::string &order_id, const std::string &symbol,
//               const std::string &side, const std::string &status,
//               double price, double qty, double filled_qty) {
//                std::cout << "[BITUNIX-ORDER] " << symbol
//                          << " " << side
//                          << " status=" << status
//                          << " price=" << price
//                          << " qty=" << qty
//                          << " filled=" << filled_qty
//                          << " order=" << order_id << "\n";
//            },
//            [](const std::string &symbol, const std::string &side,
//               double size, double avg_price, double unrealized_pnl) {
//                std::cout << "[BITUNIX-POS] " << symbol
//                          << " side=" << side
//                          << " size=" << size
//                          << " avg=" << avg_price
//                          << " upnl=" << unrealized_pnl << "\n";
//            },
//            []() {
//                std::cout << "[BITUNIX-PRIVWS] subscribed order/position\n";
//            });
//    bitunix_priv_ws->run("fapi.bitunix.com");
//    bitunix_priv_thread = std::thread(
//            [&bitunix_priv_ioc]() {
//                run_ioc_until_stopped(bitunix_priv_ioc, "BITUNIX-PRIV");
//            });// ── Public WS: depth_book1 → CrossVenueSignalEngine ──
    exec_ssl_ctx.set_default_verify_paths();
//    if (!bitunix_symbols.empty()) {
//        bitunix_pub_ssl.set_default_verify_paths();
//
//        bitunix_pub_ws = std::make_shared<BitunixPublicWS>(
//                bitunix_pub_ioc, bitunix_pub_ssl, bitunix_symbols);
//        bitunix_pub_ws->set_sharded_engine(sharded_engine);
//        bitunix_pub_ws->set_book_callback(
//                [sharded_engine](const std::string &symbol,
//                                double bid, double ask,
//                                double bid_size, double ask_size,
//                                uint64_t ts_local_ms) {
//                    sharded_engine->on_bitunix_book(symbol, bid, ask,
//                                                   bid_size, ask_size,
//                                                   ts_local_ms);
//                });
//
//         bitunix_pub_ws->set_trade_callback(
//                 [sharded_engine](const std::string& symbol,
//                                 double px, double qty, bool is_buyer_maker) {
//                     sharded_engine->on_bitunix_trade(symbol, px, qty, is_buyer_maker);
//                 });
//
//        bitunix_pub_ws->run("fapi.bitunix.com");
//        bitunix_pub_thread = std::thread(
//                [&bitunix_pub_ioc]() { run_ioc_until_stopped(bitunix_pub_ioc, "BITUNIX-PUB"); });
//        std::cout << "[MAIN] Bitunix public WS started with "
//                  << bitunix_symbols.size() << " symbols\n";
//    } else {
//        std::cout << "[MAIN] WARNING: no overlap between Bybit and Bitunix symbols\n";
//    }

    // ═══════════════════════════════════════════════════════════
    // 6) Scanner & WS Symbols (ОБЪЕДИНЕНИЕ DB + TOP LIQUID)
    // ═══════════════════════════════════════════════════════════
//    net::io_context screener_ioc;
//    auto screener = std::make_shared<Screener>(screener_ioc, ConnStr);
//    screener->set_run_tag(run_tag);
//    screener->set_registry(registry);
//    screener->load(*api);

    std::vector<std::string> scan_symbols;
    std::unordered_set<std::string> unique_symbols;

    // 1. ВСЕГДА добавляем символы, которые включены в БД (The Right Way)
    auto db_enabled = registry->enabled_symbols();
    for (const auto& s : db_enabled) {
        if (!is_stable_base(s) && s.find('-') == std::string::npos) {
            unique_symbols.insert(s);
        }
    }

    // 2. ДОБАВЛЯЕМ топ ликвидных для анализа скринером
//    auto top = api->get_top_liquid_symbols(screener->config().scan_top_n);
    auto top = api->get_top_liquid_symbols(500);
    int n_stable = 0, n_not_perp = 0, n_dated = 0, n_stock = 0;

    auto strip_usdt = [](const std::string& x) {
        return (x.size() > 4 && x.substr(x.size()-4) == "USDT")
               ? x.substr(0, x.size()-4) : x;
    };

    for (const auto& s : top) {
        if (is_stable_base(s)) { n_stable++; continue; }
        if (s.find('-') != std::string::npos) { n_dated++; continue; }

        auto inst = api->get_instrument_info(s, "linear");
        if (inst.step_size <= 0.0) { n_not_perp++; continue; }

        std::string base = strip_usdt(s);

        unique_symbols.insert(s);
    }

    // Преобразуем set обратно в vector
    scan_symbols.assign(unique_symbols.begin(), unique_symbols.end());

    std::cout << "[MAIN] Scanner/WS filter: db_enabled=" << db_enabled.size()
              << " + top_liquid=" << top.size()
              << " (filtered: stable=" << n_stable
              << ", dated=" << n_dated
              << ", not_perp=" << n_not_perp
              << ", stock=" << n_stock << ")"
              << " → TOTAL SUBSCRIBED=" << scan_symbols.size() << "\n";

    // ═══════════════════════════════════════════════════════════
    // 6b) BingX: REST-контракты + символы + private API
    //     Порядок важен: сначала символы, потом universe,
    //     потом set_symbols, только потом запуск WS.
    // ═══════════════════════════════════════════════════════════
    auto bingx_api = std::make_shared<BingxApiClient>(
            env_required("BINGX_API_KEY"),
            env_required("BINGX_API_SECRET"));

    auto bingx_all = bingx_api->get_swap_symbols();   // "BTC-USDT", ...

    std::set<std::string> scan_set(scan_symbols.begin(), scan_symbols.end());
    std::vector<std::string> bingx_symbols;        // "BTC-USDT" — для WS
    std::vector<std::string> bingx_symbols_norm;   // "BTCUSDT" — для engine

    for (const auto& s : bingx_all) {
        std::string norm;
        norm.reserve(s.size());
        for (char c : s) if (c != '-') norm.push_back(c);
        if (scan_set.count(norm)) {
            bingx_symbols.push_back(s);
            bingx_symbols_norm.push_back(norm);
        }
    }

    std::cout << "[MAIN] BingX overlap with scan_symbols: "
              << bingx_symbols.size() << " / " << scan_symbols.size() << "\n";

    // ═══════════════════════════════════════════════════════════
    // 6c) Arb universe = scan_symbols ∪ bingx_symbols_norm
    //     Собираем ОДИН раз. Никаких повторных assign ниже.
    // ═══════════════════════════════════════════════════════════
    std::set<std::string> universe_set(scan_symbols.begin(), scan_symbols.end());
    for (const auto& s : bingx_symbols_norm) {
        universe_set.insert(s);
    }
    // Если Bitunix включён — раскомментировать:
    // for (const auto& s : bitunix_symbols) universe_set.insert(s);

    arb_universe.assign(universe_set.begin(), universe_set.end());

    std::cout << "[MAIN] CRITICAL CHECK: arb_universe size = " << arb_universe.size() << "\n";
    if (!arb_universe.empty()) {
        std::cout << "[MAIN] Sample: '" << arb_universe.front()
                  << "' ... '" << arb_universe.back() << "'\n";
    } else {
        std::cerr << "[MAIN] CRITICAL ERROR: arb_universe IS EMPTY!\n";
    }

    HtxApiClient htx_api;
    auto htx_all = htx_api.get_swap_contracts();   // "BTC-USDT"

    std::vector<std::string> htx_symbols;        // "BTC-USDT"
    std::vector<std::string> htx_symbols_norm;   // "BTCUSDT"

    for (const auto& s : htx_all) {
        std::string norm;
        for (char c : s) if (c != '-') norm.push_back(c);
        if (scan_set.count(norm)) {
            htx_symbols.push_back(s);
            htx_symbols_norm.push_back(norm);
        }
    }

    std::cout << "[MAIN] HTX overlap: " << htx_symbols.size()
              << " / " << scan_symbols.size() << "\n";

    for (const auto& s : htx_symbols_norm) {
        if (universe_set.insert(s).second) arb_universe.push_back(s);
    }
    // ═══════════════════════════════════════════════════════════
    // 6d) Engine init — ПОСЛЕ сборки universe, ДО запуска WS
    // ═══════════════════════════════════════════════════════════
    sharded_engine->set_symbols(arb_universe);
    sharded_engine->set_arb_logger(arb_logger.get());

    std::cout << "[MAIN] Arb universe: " << arb_universe.size()
              << " symbols (scan=" << scan_symbols.size()
              << " bingx=" << bingx_symbols_norm.size()
              << " bitunix=" << bitunix_symbols.size() << ")\n";


    ssl::context htx_ssl(ssl::context::tlsv12_client);
    htx_ssl.set_default_verify_paths();
    std::vector<std::shared_ptr<HtxPublicWS>> htx_pub_ws_list;
    constexpr size_t kSymbolsPerConnHtx = 2;

    if (!htx_symbols.empty()) {
        for (size_t i = 0; i < htx_symbols.size(); i += kSymbolsPerConnHtx) {
            size_t end = std::min(i + kSymbolsPerConnHtx, htx_symbols.size());
            std::vector<std::string> chunk(
                    htx_symbols.begin() + i,
                    htx_symbols.begin() + end);

            auto htx_pub_ws = std::make_shared<HtxPublicWS>(
                    htx_ioc, htx_ssl, chunk);

            htx_pub_ws->set_book_callback(
                    [sharded_engine](const std::string& symbol,
                                     double bid, double ask,
                                     double bid_sz, double ask_sz,
                                     uint64_t ts_local_ms) {
                        sharded_engine->on_htx_book(symbol, bid, ask,
                                                      bid_sz, ask_sz, ts_local_ms);
                    });
            htx_pub_ws->set_trade_callback(
                    [sharded_engine](const std::string& symbol,
                                     double px, double qty, bool is_buyer_maker) {
                        sharded_engine->on_htx_trade(symbol, px, qty, is_buyer_maker);
                    });

            htx_pub_ws->run();
            htx_pub_ws_list.push_back(htx_pub_ws);

            std::cout << "[MAIN] htx public WS conn#" << htx_pub_ws_list.size()
                      << " started with " << chunk.size() << " symbols\n";
        }

        std::cout << "[MAIN] htx public WS total: "
                  << htx_pub_ws_list.size() << " connections, "
                  << htx_symbols.size() << " symbols\n";
    } else {
        std::cout << "[MAIN] htx public WS: no symbols, skipping\n";
    }

    // ═══════════════════════════════════════════════════════════
    // 6e) BingX Public WS — bookTicker + trade
    //     Захватываем shared_ptr по значению, чтобы engine жил
    //     даже если main-scope завершится.
    // ═══════════════════════════════════════════════════════════
    // ═══════════════════════════════════════════════════════════
    // 6e) BingX Public WS — разбиваем на несколько соединений
    //     Лимиты BingX: ≤10 сообщений/сек, ≤50 каналов/соединение (рекоменд.),
    //     ≤240 запросов/час. 40 символов × 2 канала = 80 каналов — ок,
    //     но по лимиту подписок 80 / 10 = 8 сек на соединение.
    // ═══════════════════════════════════════════════════════════
    ssl::context bingx_ssl(ssl::context::tlsv12_client);
    bingx_ssl.set_default_verify_paths();

    std::vector<std::shared_ptr<BingxPublicWS>> bingx_pub_ws_list;
    constexpr size_t kSymbolsPerConn = 2;

    if (!bingx_symbols.empty()) {
        for (size_t i = 0; i < bingx_symbols.size(); i += kSymbolsPerConn) {
            size_t end = std::min(i + kSymbolsPerConn, bingx_symbols.size());
            std::vector<std::string> chunk(
                    bingx_symbols.begin() + i,
                    bingx_symbols.begin() + end);

            auto ws = std::make_shared<BingxPublicWS>(
                    bingx_ioc, bingx_ssl, chunk);

            ws->set_book_callback(
                    [sharded_engine](const std::string& symbol,
                                     double bid, double ask,
                                     double bid_sz, double ask_sz,
                                     uint64_t ts_local_ms) {
                        sharded_engine->on_bingx_book(symbol, bid, ask,
                                                      bid_sz, ask_sz, ts_local_ms);
                    });
            ws->set_trade_callback(
                    [sharded_engine](const std::string& symbol,
                                     double px, double qty, bool is_buyer_maker) {
                        sharded_engine->on_bingx_trade(symbol, px, qty, is_buyer_maker);
                    });

            ws->run();
            bingx_pub_ws_list.push_back(ws);

            std::cout << "[MAIN] BingX public WS conn#" << bingx_pub_ws_list.size()
                      << " started with " << chunk.size() << " symbols\n";
        }

        std::cout << "[MAIN] BingX public WS total: "
                  << bingx_pub_ws_list.size() << " connections, "
                  << bingx_symbols.size() << " symbols\n";
    } else {
        std::cout << "[MAIN] BingX public WS: no symbols, skipping\n";
    }

    // ═══════════════════════════════════════════════════════════
    // 6f) BingX Private WS — real-trading events
    //     listenKey, ORDER_TRADE_UPDATE, ACCOUNT_UPDATE
    // ═══════════════════════════════════════════════════════════
    net::io_context bingx_priv_ioc;
    auto bingx_priv_work = net::make_work_guard(bingx_priv_ioc);
    std::thread bingx_priv_thread([&bingx_priv_ioc]() {
        auto guard = net::make_work_guard(bingx_priv_ioc);
        run_ioc_until_stopped(bingx_priv_ioc, "BINGX-PRIV");
    });

    ssl::context bingx_priv_ssl(ssl::context::tlsv12_client);
    bingx_priv_ssl.set_default_verify_paths();

    auto bingx_priv_ws = std::make_shared<BingxPrivateWS>(
            bingx_priv_ioc, bingx_priv_ssl, bingx_api);

    bingx_priv_ws->set_order_cb(
            [](const BingxPrivateWS::OrderUpdate& o) {
                std::cout << "[BINGX-ORDER] " << o.symbol
                          << " " << o.side
                          << " status=" << o.status
                          << " exec=" << o.exec_type
                          << " filled=" << o.filled_qty << "/" << o.qty
                          << " avg=" << o.avg_price
                          << " id=" << o.order_id << "\n";
                // TODO real: persist в mm_bingx_fills
            });
    bingx_priv_ws->set_balance_cb(
            [](const BingxPrivateWS::BalanceUpdate& b) {
                std::cout << "[BINGX-BAL] " << b.asset
                          << " balance=" << b.balance
                          << " equity=" << b.equity << "\n";
            });
    bingx_priv_ws->set_position_cb(
            [](const BingxPrivateWS::PositionUpdate& p) {
                std::cout << "[BINGX-POS] " << p.symbol
                          << " side=" << p.position_side
                          << " amt=" << p.position_amt
                          << " entry=" << p.entry_price << "\n";
            });

    bingx_priv_ws->run();
    std::cout << "[MAIN] BingX private WS started\n";

    // ═══════════════════════════════════════════════════════════
    // Старт ArbLogger (flush каждые 5s)
    // ═══════════════════════════════════════════════════════════
    std::cout << "[MAIN] ArbLogger started\n";

    ssl::context screener_ssl_ctx(ssl::context::tlsv12_client);
    screener_ssl_ctx.set_default_verify_paths();
//
//    auto scanner = std::make_shared<ScannerClient>(
//            screener_ioc, screener_ssl_ctx, scan_symbols, *screener);
//
//    std::thread screener_thread([&screener_ioc, scanner, screener]() {
//        scanner->run("stream.bybit.com");
//        screener->start();
//        run_ioc_until_stopped(screener_ioc, "SCREENER");
//    });


    auto ws_client = std::make_shared<BybitWSClient>(
            bybit_ioc,              // ioc
            exec_ssl_ctx,         // ctx
            scan_symbols,         // symbols
            nullptr,              // executor
            pos_ioc,              // pos_ioc   ← сюда, а не в начало
            *api,                 // api
            "/v5/public/linear",  // ws_path
            /*auxiliary=*/false,  // auxiliary
            ConnStr);             // pg_conn_str

    ws_client->set_paper_exchange(paper_ptr);
    ws_client->set_initial_balance(cfg.initial_balance_usd);
    ws_client->set_mm_registry(registry);
    ws_client->set_sharded_engine(sharded_engine);
// ── CH Writer для Фазы 1 (data collection) ──
// ── CH Writer для Фазы 1 (data collection) ──
// ── CH Writer для Фазы 1 (data collection) ──
    ch::Credentials ch_cred;
    ch_cred.host     = env_or("CH_HOST", "localhost");
    ch_cred.port     = std::stoi(env_or("CH_PORT", "9000"));
    ch_cred.user     = env_or("CH_USER", "robot");
    ch_cred.password = env_required("CH_PASSWORD");

// ── main-scope: всё, что нужно в shutdown и через async ──
    std::shared_ptr<ch::Writer>       ch_writer;
    std::shared_ptr<BinancePublicWS>  binance_pub_ws;
    net::io_context                    binance_pub_ioc;
    auto binance_lag_monitor = std::make_unique<IoCLagMonitor>(binance_pub_ioc, "BINANCE");
    std::thread                        binance_pub_thread;
    ssl::context                       binance_ssl(ssl::context::tlsv12_client);

    try {
// ═══ CH пишет ВСЕ символы с 3 бирж, не только MM-торгуемые ═══
        // arb_universe = scan_symbols (~230) ∪ bitunix_symbols (~3)
        // Это перекрывает все подписки WS
        ch_writer = std::make_shared<ch::Writer>(ch_cred, arb_universe);
        ws_client->set_ch_writer(ch_writer);
//        if (bitunix_pub_ws) bitunix_pub_ws->set_ch_writer(ch_writer);
        std::cout << "[MAIN] CH-Writer attached\n";

        // ── Binance (public WS, no API key) ──
        // ── Binance (public WS, no API key) ──
        // Расширяем: вместо exec_symbols (~20) берём весь arb_universe ∩ Binance
        auto binance_all_perps = fetch_binance_perpetuals();
        std::set<std::string> binance_set(binance_all_perps.begin(),
                                          binance_all_perps.end());

        std::vector<std::string> binance_symbols;
        binance_symbols.reserve(arb_universe.size());
        for (const auto& s : arb_universe) {
            if (binance_set.count(s)) binance_symbols.push_back(s);
        }

        std::cout << "[MAIN] Binance overlap with arb_universe: "
                  << binance_symbols.size() << " / " << arb_universe.size() << "\n";

        if (!binance_symbols.empty()) {
            binance_ssl.set_default_verify_paths();

            binance_pub_ws = std::make_shared<BinancePublicWS>(
                    binance_pub_ioc, binance_ssl, binance_symbols);
            binance_pub_ws->set_ch_writer(ch_writer);
            binance_pub_ws->set_sharded_engine(sharded_engine);
            // ═══ NEW: wire Binance → signal engine (для arb detection) ═══
            binance_pub_ws->set_book_callback(
                    [sharded_engine](const std::string& symbol,
                                    double bid, double ask,
                                    double bs, double as,
                                    uint64_t ts_local_ms) {
                        sharded_engine->on_binance_book(symbol, bid, ask, bs, as, ts_local_ms);
                    });
            binance_pub_ws->set_trade_callback(
                    [sharded_engine](const std::string& symbol,
                                    double px, double qty, bool is_buyer_maker) {
                        sharded_engine->on_binance_trade(symbol, px, qty, is_buyer_maker);
                    });

            binance_pub_ws->run();

            binance_pub_thread = std::thread([&binance_pub_ioc]() {
                run_ioc_until_stopped(binance_pub_ioc, "BINANCE");
            });
            std::cout << "[MAIN] Binance public WS started with "
                      << binance_symbols.size() << " symbols\n";
        } else {
            std::cout << "[MAIN] Binance: no overlap, skipping\n";
        }
    } catch (const std::exception& e) {
        std::cerr << "[MAIN] CH-Writer init failed: " << e.what()
                  << " — continuing without CH\n";
    }
    // Прокидываем set Bitunix-символов ДО init_mm_strategies.
    // is_bitunix_symbol() будет использоваться в create_mm_for_symbol.
//    ws_client->set_bitunix_symbols(
//            std::set<std::string>(bitunix_symbols.begin(), bitunix_symbols.end()));
//    std::cout << "[MAIN] ws_client bitunix_symbols: "
//              << bitunix_symbols.size() << "\n";

//    paper_ptr->set_fill_callback(
//            [ws_client_weak = std::weak_ptr<BybitWSClient>(ws_client)]
//                    (const ExchangeExecution& e) {
//                auto ws = ws_client_weak.lock();
//                if (!ws) return;
//                ws->on_paper_fill(e);
//            });

    // ═══════════════════════════════════════════════════════════════
// OKX Public WS — executable venue (BBO)
// ═══════════════════════════════════════════════════════════════
    ssl::context okx_pub_ssl(ssl::context::tlsv12_client);
    okx_pub_ssl.set_default_verify_paths();
    net::io_context okx_pub_ioc;
    auto okx_lag_monitor = std::make_unique<IoCLagMonitor>(okx_pub_ioc, "OKX-PUB");

// OKX принимает инстансы в формате BTC-USDT-SWAP; конверсия внутри OKXPublicWS
    std::vector<std::string> okx_symbols = arb_universe;

    auto okx_pub_ws = std::make_shared<OKXPublicWS>(
            okx_pub_ioc, okx_pub_ssl, okx_symbols);
    okx_pub_ws->set_sharded_engine(sharded_engine);
    okx_pub_ws->set_book_callback(
            [sharded_engine](const std::string& symbol,
                            double bid, double ask,
                            double bid_sz, double ask_sz,
                            uint64_t ts_local_ms) {
                sharded_engine->on_okx_book(symbol, bid, ask, bid_sz, ask_sz, ts_local_ms);
            });
    okx_pub_ws->set_trade_callback(
            [sharded_engine](const std::string& symbol,
                             double px, double qty, bool is_buyer_maker) {
                sharded_engine->on_okx_trade(symbol, px, qty, is_buyer_maker);
            });

    okx_pub_ws->run();
    std::thread okx_pub_thread([&okx_pub_ioc]() {
        run_ioc_until_stopped(okx_pub_ioc, "OKX-PUB");
    });
    std::cout << "[MAIN] OKX public WS started with "
              << okx_symbols.size() << " symbols\n";

// ═══════════════════════════════════════════════════════════════
// OKX Private WS — торговля (place order / fills)
// ═══════════════════════════════════════════════════════════════
    ssl::context okx_priv_ssl(ssl::context::tlsv12_client);
    okx_priv_ssl.set_default_verify_paths();
    net::io_context okx_priv_ioc;

    auto okx_priv_ws = std::make_shared<OKXWsClient>(
            okx_priv_ioc, okx_priv_ssl,
            OKXApiKey, OKXSecret, OKXPassphrase);

    okx_priv_ws->set_order_callback(
            [](const std::string& inst_id, const std::string& ord_id,
               const std::string& state, double fill_sz, double avg_px,
               const std::string& side, uint64_t ts) {
                std::cout << "[OKX-ORDER] " << inst_id << " " << side
                          << " state=" << state
                          << " filled=" << fill_sz
                          << " avgPx=" << avg_px
                          << " ordId=" << ord_id << "\n";
            });

    okx_priv_ws->set_fill_callback(
            [](const std::string& inst_id, const std::string& ord_id,
               double fill_sz, double fill_px,
               const std::string& side, const std::string& exec_type, uint64_t ts) {
                std::cout << "[OKX-FILL] " << inst_id << " " << side
                          << " " << exec_type
                          << " sz=" << fill_sz
                          << " px=" << fill_px
                          << " ordId=" << ord_id << "\n";
            });

    okx_priv_ws->run();
    std::thread okx_priv_thread([&okx_priv_ioc]() {
        run_ioc_until_stopped(okx_priv_ioc, "OKX-PRIV");
    });
    std::cout << "[MAIN] OKX private WS started\n";
    auto okx_api = std::make_shared<OKXApiClient>(OKXApiKey, OKXSecret, OKXPassphrase);
    auto okx_btc = okx_api->get_instrument("BTC-USDT-SWAP");
    std::cout << "[MAIN] OKX BTC-USDT-SWAP: ctVal=" << okx_btc.ct_val
              << " tick=" << okx_btc.tick_size
              << " lot=" << okx_btc.lot_size
              << " valid=" << (okx_btc.is_valid ? "yes" : "no") << "\n";

    // ═══════════════════════════════════════════════════════════
    // 7) Cleanup stale OPEN orders
    // ═══════════════════════════════════════════════════════════
    try {
        auto cleanup_conn = std::make_shared<pqxx::connection>(ConnStr);
        pqxx::work txn(*cleanup_conn);
        int64_t now_ms = std::chrono::duration_cast<std::chrono::milliseconds>(
                std::chrono::system_clock::now().time_since_epoch()).count();
        auto res = txn.exec(
                "UPDATE mm_orders SET status='CANCELLED', "
                "cancel_reason='STALE_ON_START', cancel_time=$1 "
                "WHERE status IN ('OPEN','PARTIALLY_FILLED')",
                pqxx::params{now_ms});
        txn.commit();
        std::cout << "[MAIN] cleaned up " << res.affected_rows()
                  << " stale OPEN orders\n";
    } catch (const std::exception& e) {
        std::cerr << "[MAIN] cleanup error: " << e.what() << "\n";
    }

    // ═══════════════════════════════════════════════════════════
    // 8) Запуск Executor
    // ═══════════════════════════════════════════════════════════
    ws_client->run("stream.bybit.com", "443", "/v5/public/linear");
    ws_client->start_pos_manage();
    std::thread exec_thread([&exec_ioc]() { run_ioc_until_stopped(exec_ioc, "EXEC"); });

    // ═══════════════════════════════════════════════════════════
    // 9) Warmup (умный: выход по стагнации прогресса)
    // ═══════════════════════════════════════════════════════════
    std::cout << "[MAIN] warming up WS books for "
              << scan_symbols.size() << " symbols...\n";
    auto warmup_start    = std::chrono::steady_clock::now();
    auto warmup_deadline = warmup_start + std::chrono::seconds(500);
    auto last_progress   = warmup_start;      // ← ДОБАВИТЬ
    int  last_ready_real = 0;                 // ← ДОБАВИТЬ
    int  last_ready      = -1;

    std::cout << clr::cyan << "Warming up WS books" << clr::reset << "\n";
    while (std::chrono::steady_clock::now() < warmup_deadline) {
        int ready = ws_client->count_symbols_with_book();
        int total = static_cast<int>(scan_symbols.size());

        // ── отслеживание прогресса ──
        if (ready != last_ready_real) {
            last_progress   = std::chrono::steady_clock::now();
            last_ready_real = ready;
        }

        if (ready != last_ready) {
            int pct = total > 0 ? (ready * 100 / total) : 0;
            int filled = ready * 30 / std::max(1, total);
            std::string bar;
            bar.reserve(30 * 3);
            for (int i = 0; i < filled; ++i) bar += "█";
            for (int i = 0; i < 30 - filled; ++i) bar += "░";
            const char* color = pct >= 70 ? clr::green : clr::yellow;
            std::cout << "\r  " << color << "[" << bar << "]" << clr::reset
                      << "  " << pad_l(std::to_string(ready) + "/" + std::to_string(total), 7)
                      << "  " << pct << "%"
                      << std::flush;
            last_ready = ready;
        }

        if (ready >= total * 70 / 100) break;

        // ── стагнация: 90 сек без прогресса → выходим ──
        auto stalled_for = std::chrono::steady_clock::now() - last_progress;
        if (std::chrono::duration_cast<std::chrono::seconds>(stalled_for).count() > 90) {
            std::cout << "\n";
            std::cerr << "[WARMUP] no progress for 90s — stopping early\n";
            break;
        }

        std::this_thread::sleep_for(std::chrono::milliseconds(500));
    }
    std::cout << "\n\n";

    int final_ready = ws_client->count_symbols_with_book();
    std::cout << "[MAIN] warmup done: " << final_ready
              << "/" << scan_symbols.size() << " ready\n";

    // ═══ ДИАГНОСТИКА: какие символы не загрузились ═══
    if (final_ready < static_cast<int>(scan_symbols.size())) {
        std::set<std::string> with_book = ws_client->symbols_with_book();
        std::vector<std::string> missing;
        missing.reserve(scan_symbols.size());
        for (const auto& s : scan_symbols) {
            if (!with_book.count(s)) missing.push_back(s);
        }
        std::cerr << "[WARMUP-MISSING] " << missing.size()
                  << " symbols без book data:\n";
        for (size_t i = 0; i < missing.size() && i < 30; ++i) {
            std::cerr << "  " << missing[i] << "\n";
        }
        if (missing.size() > 30) {
            std::cerr << "  ... и ещё " << (missing.size() - 30) << "\n";
        }
    }

// ═══ ДИАГНОСТИКА ═══
    if (final_ready < static_cast<int>(scan_symbols.size())) {
        std::set<std::string> with_book = ws_client->symbols_with_book();  // нужен accessor
        std::vector<std::string> missing;
        for (const auto& s : scan_symbols) {
            if (!with_book.count(s)) missing.push_back(s);
        }
        std::cerr << "[WARMUP-MISSING] " << missing.size()
                  << " symbols без book data:\n";
        for (size_t i = 0; i < missing.size() && i < 30; ++i) {
            std::cerr << "  " << missing[i] << "\n";
        }
        if (missing.size() > 30) {
            std::cerr << "  ... и ещё " << (missing.size() - 30) << "\n";
        }
    }

    if (paper_ptr != nullptr) {
        std::set<std::string> active_set(exec_symbols.begin(), exec_symbols.end());
        int closed = paper_ptr->close_orphan_positions(active_set);
        if (closed > 0) {
            std::cout << "[MAIN] closed " << closed << " orphan positions\n";
        } else {
            std::cout << "[MAIN] no orphan positions to clean\n";
        }
    }

    // ═══════════════════════════════════════════════════════════
    // 10) Init MM
    // ═══════════════════════════════════════════════════════════
// ═══════════════════════════════════════════════════════════
// MM ОТКЛЮЧЕНА — фокус на cross-venue arb
// Движки (tp_engine_, cluster_, hma_) создаются в
// create_mm_for_symbol — оставляем без изменений, они нужны
// для ArbConfidence фильтра
// ═══════════════════════════════════════════════════════════
    std::cout << "[MAIN] MM strategy DISABLED — arb-only mode\n";
    std::atomic<bool> mm_done{true};   // skip
    std::thread mm_thread;             // empty

// Для arb confidence нам нужны движки, поэтому создаём MM
// strategies (но НЕ запускаем их tick — только движки)
    ws_client->init_mm_strategies(*exchange);
    std::cout << "[MAIN] engines initialized (tp, cluster, hma) for arb confidence\n";
    std::cout << "[MAIN] MM strategies NOT ticking — see start_pos_manage\n";

    auto mm_deadline = std::chrono::steady_clock::now() + std::chrono::seconds(240);
    while (!mm_done && std::chrono::steady_clock::now() < mm_deadline) {
        std::this_thread::sleep_for(std::chrono::milliseconds(200));
    }

    if (mm_done) {
        if (mm_thread.joinable()) {
            mm_thread.join();
        }
        std::cout << "[MAIN] MM initialized with run_tag=" << run_tag << "\n";
        std::cout << "\n" << clr::bold << clr::green
                  << "══════════════════════════════════════════════════════════\n"
                  << "  BOT READY  (log: logs/mm.log)\n"
                  << "══════════════════════════════════════════════════════════\n"
                  << clr::reset;
        std::cout << "  " << clr::cyan << "Trading symbols: " << clr::reset
                  << exec_symbols.size() << "\n";

        std::cout << "  " << clr::cyan << "Binance overlap: " << clr::reset
                  << /* binance_symbols.size() */ 0 << "\n";
        std::cout << "  " << clr::cyan << "CH-Writer:       " << clr::reset;
        if (ch_writer) std::cout << clr::green << "connected" << clr::reset;
        else           std::cout << clr::red << "disabled" << clr::reset;
        std::cout << "\n\n";

// Registry sync отключён — MM strategies больше не нужны
// (при возвращении MM — раскомментировать)
// ws_client->start_registry_sync();
        std::cout << clr::cyan << "[MAIN] Registry sync enabled (30s interval)"
                  << clr::reset << "\n";
    } else {
        std::cerr << "[MAIN] init_mm_strategies TIMEOUT 240s — "
                     "running WITHOUT MM (strategies="
                  << ws_client->currently_trading_symbols().size() << ")\n";
        mm_thread.detach();
    }
    std::cout << "[MAIN] running. Ctrl+C to stop. log: logs/mm.log\n";
    // ═══════════════════════════════════════════════════════════
    // 11) SlowLoop Supervisor
    // ═══════════════════════════════════════════════════════════
//    net::io_context supervisor_ioc;
//    SlowLoopSupervisor::Config supervisor_cfg;
//    supervisor_cfg.check_interval_sec = 30;
//    supervisor_cfg.enabled            = true;
//
//    auto supervisor = std::make_shared<SlowLoopSupervisor>(
//            exec_ioc, supervisor_ioc, ConnStr, registry,
//            std::weak_ptr<BybitWSClient>(ws_client),
//            supervisor_cfg);
//
//    supervisor->start();
//    std::thread supervisor_thread(
//            [&supervisor_ioc]() { run_ioc_until_stopped(supervisor_ioc, "SUPERVISOR"); });
//    std::cout << "[MAIN] SlowLoop supervisor started\n";

    // ═══════════════════════════════════════════════════════════
    // 12) Main loop — только stats, drain живёт в pos_manage_timer
    // ═══════════════════════════════════════════════════════════
    // NOTE: signal_engine->drain() НЕ вызывается здесь — он уже
    // вызывается из BybitWSClient::start_pos_manage (ASIO thread).
    // Два consumer'а = race на states_ → segfault.
    std::cout << "[MAIN] entering main loop (arb stats every 60s)\n";
    uint64_t last_arb_stats_log = 0;
    while (!g_stop) {
        std::this_thread::sleep_for(500ms);

        uint64_t now = std::chrono::duration_cast<std::chrono::milliseconds>(
                std::chrono::system_clock::now().time_since_epoch()).count();

        if (now - last_arb_stats_log > 60'000) {
            last_arb_stats_log = now;
            std::cout << "[ARB-STATS] logged=" << arb_logger->total_recorded()
                      << " flushed=" << arb_logger->total_flushed() << "\n";

            auto ps = arb_paper_exec->get_stats();
            // Существующая cross-follower статистика
            double fill_rate = ps.total_executed > 0
                               ? 100.0 * ps.filled / ps.total_executed : 0.0;
            std::cout << "[PAPER-EXEC] cross: total=" << ps.total_executed
                      << " filled=" << ps.filled
                      << " fill_rate=" << std::fixed << std::setprecision(1)
                      << fill_rate << "%\n" << std::defaultfloat;

            // ═══ Directional статистика ═══
            double dir_win_rate = ps.dir_closed > 0
                                  ? 100.0 * ps.dir_profitable / ps.dir_closed : 0.0;
            double dir_avg_pnl = ps.dir_closed > 0
                                 ? ps.dir_sum_pnl_bps / ps.dir_closed : 0.0;

            std::cout << "[DIR-STATS] signals=" << ps.dir_signals
                      << " skip_move=" << ps.dir_skipped_move
                      << " skip_net=" << ps.dir_skipped_net
                      << " skip_spread=" << ps.dir_skipped_spread
                      << " opened=" << ps.dir_opened
                      << " closed=" << ps.dir_closed
                      << " conv=" << ps.dir_conv_exits
                      << " timeout=" << ps.dir_timeout_exits
                      << " sl=" << ps.dir_sl_exits
                      << " win_rate=" << std::fixed << std::setprecision(1)
                      << dir_win_rate << "%"
                      << " avg_pnl=" << std::setprecision(2) << dir_avg_pnl << "bps";
        }

    }

    // ═══════════════════════════════════════════════════════════
    // 13) Shutdown (порядок важен: WS → ioc → threads)
    // ═══════════════════════════════════════════════════════════
    pos_work.reset();
    pos_ioc.stop();
    if (pos_thread.joinable()) pos_thread.join();
    std::cout << "\n[MAIN] stopping...\n";
    bybit_work.reset();
    bybit_ioc.stop();
    if (bybit_thread.joinable()) bybit_thread.join();
    // ═══ NEW: final arb flush ═══
    if (arb_logger) {
        arb_logger->stop();   // final flush
        std::cout << "[MAIN] ArbLogger stopped (total="
                  << arb_logger->total_recorded() << ")\n";
    }

    if (binance_pub_ws) binance_pub_ws->stop();
    binance_pub_ioc.stop();
    if (binance_pub_thread.joinable()) binance_pub_thread.join();
    for (auto& ws : bingx_pub_ws_list) {
        if (ws) ws->stop();
    }
    bingx_pub_ws_list.clear();
    bingx_work.reset();
    bingx_ioc.stop();
    if (bingx_thread.joinable()) bingx_thread.join();
//    supervisor->stop();
//    supervisor_ioc.stop();
//    if (supervisor_thread.joinable()) supervisor_thread.join();

//    if (bitunix_pub_ws)  bitunix_pub_ws->stop();
//    bitunix_pub_ioc.stop();
//    if (bitunix_pub_thread.joinable()) bitunix_pub_thread.join();
//
//    if (bitunix_priv_ws) bitunix_priv_ws->stop();
//    std::this_thread::sleep_for(std::chrono::milliseconds(100));
//    bitunix_priv_ioc.stop();
//    if (bitunix_priv_thread.joinable()) bitunix_priv_thread.join();

//    screener_ioc.stop();
//    if (screener_thread.joinable()) screener_thread.join();
    if (bingx_priv_ws) bingx_priv_ws->stop();
    bingx_priv_work.reset();
    bingx_priv_ioc.stop();
    if (bingx_priv_thread.joinable()) bingx_priv_thread.join();
    if (okx_priv_ws) okx_priv_ws->stop();
    okx_priv_ioc.stop();
    if (okx_priv_thread.joinable()) okx_priv_thread.join();

    if (okx_pub_ws) okx_pub_ws->stop();
    okx_pub_ioc.stop();
    if (okx_pub_thread.joinable()) okx_pub_thread.join();

    exec_ioc.stop();
    if (exec_thread.joinable()) exec_thread.join();

    for (auto& ws : htx_pub_ws_list) {
        if (ws) ws->stop();
    }
    htx_pub_ws_list.clear();
    htx_work.reset();
    htx_ioc.stop();
    if (htx_thread.joinable()) htx_thread.join();

    for (const auto& sym : ws_client->currently_trading_symbols()) {
        try { ws_client->disable_symbol(sym); } catch (...) {}
    }

    if (ch_writer) ch_writer->flush_now();
    if (exec_thread.joinable()) exec_thread.join();

    try {
        pqxx::connection conn(ConnStr);
        pqxx::work txn(conn);
        txn.exec(
                "UPDATE mm_runs SET stopped_at = NOW() WHERE run_tag = $1",
                pqxx::params{run_tag});
        txn.commit();
    } catch (...) {}

    std::cout << "[MAIN] done\n";
    return EXIT_SUCCESS;
}