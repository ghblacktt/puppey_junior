#include "live_order_router.h"
#include "bybit/bybit_private_ws.h"
#include "bybit/bybit_trade_ws.h"
#include "bybit/bybit_api_client.h"
#include <nlohmann/json.hpp>
#include <iostream>
#include <chrono>

namespace arb {

    namespace {
        uint64_t now_ms() {
            return std::chrono::duration_cast<std::chrono::milliseconds>(
                    std::chrono::system_clock::now().time_since_epoch()).count();
        }

        OrderStatus bybit_status_to_order_status(const std::string& s) {
            if (s == "New")             return OrderStatus::ACK;
            if (s == "PartiallyFilled") return OrderStatus::PARTIAL;
            if (s == "Filled")          return OrderStatus::FILLED;
            if (s == "Cancelled")       return OrderStatus::CANCELED;
            if (s == "Rejected")        return OrderStatus::REJECTED;
            if (s == "PendingCancel")   return OrderStatus::CANCELED;
            if (s == "Deactivated")     return OrderStatus::CANCELED;
            return OrderStatus::UNKNOWN;
        }
    } // namespace

    LiveOrderRouter::LiveOrderRouter(boost::asio::io_context& ioc, const ArbConfig& cfg)
            : ioc_(ioc), cfg_(cfg),
              rest_pool_(std::make_unique<boost::asio::thread_pool>(2)) {}

    LiveOrderRouter::~LiveOrderRouter() {
        if (rest_pool_) rest_pool_->join();
    }

    void LiveOrderRouter::set_on_update(OrderUpdateCb cb) {
        on_update_ = std::move(cb);
    }

    std::string LiveOrderRouter::make_cid(const std::string& tag) {
        uint64_t seq = next_cid_seq_.fetch_add(1, std::memory_order_relaxed);
        return tag + "_" + std::to_string(seq);
    }

    void LiveOrderRouter::emit(const OrderUpdate& u) {
        if (on_update_) on_update_(u);
    }

// ════════════════════════════════════════════════════════════════════
// IOrderRouter::submit
// ════════════════════════════════════════════════════════════════════
    void LiveOrderRouter::submit(const OrderRequest& req) {
        if (req.venue == "bybit") {
            if (!bybit_ws_trade_) {
                OrderUpdate u;
                u.client_order_id = req.client_order_id;
                u.venue = req.venue;
                u.symbol = req.symbol;
                u.order_qty = req.qty;
                u.status = OrderStatus::REJECTED;
                u.reject_reason = "NO_BYBIT_TRADE_WS";
                u.recv_ts_ms = now_ms();
                emit(u);
                return;
            }

            PendingOrder ctx;
            ctx.symbol       = req.symbol;
            ctx.venue        = req.venue;
            ctx.venue_symbol = req.symbol;      // Bybit = "BTCUSDT"
            ctx.qty_coins    = req.qty;
            ctx.price        = req.price;
            ctx.type         = req.type;
            ctx.side         = req.side;
            ctx.strategy_tag = req.strategy_tag;
            ctx.ref_id       = req.ref_id;
            ctx.submit_ts_ms = now_ms();

            {
                std::lock_guard lk(pending_mtx_);

                // Periodic cleanup старых pending (>5 min)
                if (pending_.size() > 1000) {
                    auto cutoff = ctx.submit_ts_ms - 300'000;
                    for (auto it = pending_.begin(); it != pending_.end(); ) {
                        if (it->second.submit_ts_ms < cutoff) it = pending_.erase(it);
                        else ++it;
                    }
                }

                pending_[req.client_order_id] = ctx;
            }

            // Отправляем в thread_pool — не блокируем ioc
            auto self = this;
            boost::asio::post(*rest_pool_, [self, req, ctx]() {
                self->submit_bybit(req, ctx);
            });
            return;
        }

        // остальные venue — TODO
        OrderUpdate u;
        u.client_order_id = req.client_order_id;
        u.venue = req.venue;
        u.symbol = req.symbol;
        u.order_qty = req.qty;
        u.status = OrderStatus::REJECTED;
        u.reject_reason = "UNSUPPORTED_VENUE_" + req.venue;
        u.recv_ts_ms = now_ms();
        emit(u);
    }

    void LiveOrderRouter::cancel(const std::string& /*client_order_id*/) {
        // TODO: ws_trade->cancel_order с req_id = client_order_id
    }

    void LiveOrderRouter::reconcile_open_orders() {
        std::cout << "[LIVE-ROUTER] reconcile: TODO\n";
    }

// ════════════════════════════════════════════════════════════════════
// Bybit WS-submit через BybitTradeWSClient
// ════════════════════════════════════════════════════════════════════
    void LiveOrderRouter::submit_bybit(const OrderRequest& req, PendingOrder ctx) {
        // Квантование цены/qty через BybitApiClient::format_* — строки с правильным
        // шагом. Это критично — иначе биржа отклонит с "Qty invalid".
        std::string qty_str = bybit_api_
                              ? bybit_api_->format_qty(ctx.symbol, req.qty)
                              : std::to_string(req.qty);

        nlohmann::json args = {
                {"category", "linear"},
                {"symbol",   ctx.symbol},
                {"side",     (req.side == Side::BUY) ? "Buy" : "Sell"},
                {"orderType",(req.type == OrderType::MARKET) ? "Market" : "Limit"},
                {"qty",      qty_str},
                {"orderLinkId", req.client_order_id}
        };

        if (req.type == OrderType::LIMIT) {
            std::string px_str = bybit_api_
                                 ? bybit_api_->format_price(ctx.symbol, req.price)
                                 : std::to_string(req.price);
            args["price"] = px_str;
            args["timeInForce"] =
                    (req.tif == TimeInForce::IOC)       ? "IOC"      :
                    (req.tif == TimeInForce::FOK)       ? "FOK"      :
                    (req.tif == TimeInForce::POST_ONLY) ? "PostOnly" : "GTC";
        }

        // req_id = client_order_id — корреляция на ack-failure
        bybit_ws_trade_->create_order(args, req.client_order_id);

        std::cout << "[LIVE-BYBIT] submit sent: sym=" << ctx.symbol
                  << " qty=" << qty_str
                  << " side=" << (req.side == Side::BUY ? "Buy" : "Sell")
                  << " type=" << (req.type == OrderType::MARKET ? "Mkt" : "Lmt")
                  << " cid=" << req.client_order_id << "\n";
    }

// ════════════════════════════════════════════════════════════════════
// Attach: запоминаем указатели. Callbacks должны быть привязаны при
// создании WS (у них нет setters). См. main.cpp — там создаём через lambdas.
// ════════════════════════════════════════════════════════════════════
    void LiveOrderRouter::attach_bybit(std::shared_ptr<BybitPrivateWSClient> ws_private,
                                       std::shared_ptr<BybitTradeWSClient>   ws_trade,
                                       std::shared_ptr<BybitApiClient>      api) {
        bybit_ws_private_ = ws_private;
        bybit_ws_trade_   = ws_trade;
        bybit_api_        = api;

        std::cout << "[LIVE-ROUTER] Bybit attached (private="
                  << (ws_private ? "ok" : "null")
                  << ", trade=" << (ws_trade ? "ok" : "null")
                  << ", api=" << (api ? "ok" : "null") << ")\n";
    }

// ════════════════════════════════════════════════════════════════════
// WS ORDER CALLBACK — приходит из BybitPrivateWSClient (WS thread).
// Внутри есть mutex, но emit должен идти в ioc_ thread → post.
// ════════════════════════════════════════════════════════════════════
    void LiveOrderRouter::on_bybit_ws_order(
            const std::string& symbol,
            const std::string& order_id,
            const std::string& order_link_id,
            const std::string& side,
            const std::string& order_status,
            double qty,
            double cum_exec_qty,
            double avg_px) {

        std::string cid = order_link_id;
        if (cid.empty()) {
            std::lock_guard lk(pending_mtx_);
            auto oid_it = oid_to_cid_.find(order_id);
            if (oid_it == oid_to_cid_.end()) {
                std::cerr << "[LIVE-BYBIT] unknown order_id=" << order_id
                          << " sym=" << symbol
                          << " status=" << order_status << "\n";
                return;
            }
            cid = oid_it->second;
        }

        OrderUpdate u;
        bool emit_now = false;

        {
            std::lock_guard lk(pending_mtx_);
            auto pit = pending_.find(cid);
            if (pit == pending_.end()) {
                // Стратегия уже забыла (timeout) — игнор
                std::cerr << "[LIVE-BYBIT] orphan order cb: cid=" << cid
                          << " status=" << order_status << "\n";
                return;
            }
            auto& ctx = pit->second;

            // Пополняем oid_to_cid для быстрого поиска
            if (!order_id.empty()) {
                oid_to_cid_[order_id] = cid;
                ctx.exchange_order_id = order_id;
            }

            OrderStatus new_status = bybit_status_to_order_status(order_status);

            // Дедуп: если cum не вырос и статус нетерминальный — пропуск
            if (std::abs(cum_exec_qty - ctx.last_emit_cum) < 1e-12 &&
                new_status != OrderStatus::FILLED &&
                new_status != OrderStatus::CANCELED &&
                new_status != OrderStatus::REJECTED) {
                return;
            }
            ctx.cum_fill_qty = cum_exec_qty;
            ctx.last_emit_cum = cum_exec_qty;

            u.client_order_id   = cid;
            u.exchange_order_id = order_id;
            u.venue             = ctx.venue;
            u.symbol            = ctx.symbol;
            u.order_qty         = ctx.qty_coins;
            u.cum_fill_qty      = cum_exec_qty;
            u.avg_fill_px       = avg_px;
            u.status            = new_status;
            u.recv_ts_ms        = now_ms();

            if (new_status == OrderStatus::FILLED
                || new_status == OrderStatus::CANCELED
                || new_status == OrderStatus::REJECTED) {
                pending_.erase(pit);
            }
            emit_now = true;
        }

        if (emit_now) {
            // post в ioc_ thread — стратегия остаётся single-threaded
            boost::asio::post(ioc_, [this, u]() { emit(u); });
        }
    }

    void LiveOrderRouter::on_bybit_ws_execution(
            const std::string& symbol,
            const std::string& order_id,
            const std::string& order_link_id,
            const std::string& side,
            const std::string& exec_id,
            double exec_px, double exec_qty,
            double exec_fee, const std::string& exec_type,
            bool is_maker, uint64_t exec_time) {

        // MVP: no-op. Order-топик даёт cumExecQty + avgPrice — этого достаточно
        // для OrderUpdate. Execution-топик используем позже для per-fill событий.
        (void)symbol; (void)order_id; (void)order_link_id; (void)side;
        (void)exec_id; (void)exec_px; (void)exec_qty; (void)exec_fee;
        (void)exec_type; (void)is_maker; (void)exec_time;
    }

// ════════════════════════════════════════════════════════════════════
// TRADE WS ACK — обработка ack от BybitTradeWSClient (WS thread)
// ════════════════════════════════════════════════════════════════════
    void LiveOrderRouter::on_bybit_trade_ack(const std::string& req_id,
                                             int ret_code,
                                             const std::string& ret_msg,
                                             const std::string& order_id,
                                             const std::string& order_link_id) {
        // req_id = client_order_id (мы так задали в submit_bybit)
        std::string cid = req_id;
        if (cid.empty()) cid = order_link_id;

        if (cid.empty()) {
            std::cerr << "[LIVE-BYBIT-ACK] no req_id/link — can't correlate: "
                      << "ret_code=" << ret_code << " msg=" << ret_msg << "\n";
            return;
        }

        OrderUpdate u;
        bool emit_now = false;

        {
            std::lock_guard lk(pending_mtx_);
            auto pit = pending_.find(cid);
            if (pit == pending_.end()) {
                // Либо уже обработан, либо стратегия забыла. Тихо.
                return;
            }
            auto& ctx = pit->second;

            // Сохраняем exchange order_id из ack (успешного)
            if (!order_id.empty()) {
                oid_to_cid_[order_id] = cid;
                ctx.exchange_order_id = order_id;
            }

            if (ret_code != 0) {
                // Failure: ack содержит только ret_code/ret_msg — эмитим REJECTED
                u.client_order_id = cid;
                u.exchange_order_id = order_id;
                u.venue = ctx.venue;
                u.symbol = ctx.symbol;
                u.order_qty = ctx.qty_coins;
                u.status = OrderStatus::REJECTED;
                u.reject_code = std::to_string(ret_code);
                u.reject_reason = ret_msg;
                u.recv_ts_ms = now_ms();
                pending_.erase(pit);
                emit_now = true;
            }
            // Success ack — не эмитим, ждём order-топик (он даст Filled/PartiallyFilled).
            // order_id сохранили — теперь oid_to_cid валиден для последующих callback'ов.
        }

        if (emit_now) {
            boost::asio::post(ioc_, [this, u]() { emit(u); });
        }
    }

} // namespace arb