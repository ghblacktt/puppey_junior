#include "paper_order_router.h"
#include <algorithm>
#include <chrono>
#include <cmath>
#include <iostream>
#include "paper_execution_model.h"

namespace arb {

    namespace {

        uint64_t now_ms() {
            return std::chrono::duration_cast<std::chrono::milliseconds>(
                    std::chrono::system_clock::now().time_since_epoch()).count();
        }

    } // namespace

    PaperOrderRouter::PaperOrderRouter(boost::asio::io_context& ioc)
            : ioc_(ioc), rng_(std::random_device{}()) {}

    void PaperOrderRouter::set_on_update(OrderUpdateCb cb) {
        on_update_ = std::move(cb);
    }

    void PaperOrderRouter::submit(const OrderRequest& req) {
        // Откладываем на одну итерацию event loop.
        // Это даёт ~50 мкс задержки (тик timer в paper = 50 мкс) и сохраняет
        // асинхронную семантику как в live. Для 1:1 статистики это пренебрежимо.
        auto self = this;   // router переживает стратегию
        boost::asio::post(ioc_, [self, req]() {
            self->process_submit(req);
        });
    }

    void PaperOrderRouter::cancel(const std::string& /*client_order_id*/) {
        // Paper: ордер исполняется за 1 итерацию event loop, к моменту cancel
        // он уже либо FILLED, либо REJECTED. No-op.
    }

    void PaperOrderRouter::process_submit(const OrderRequest& req) {
        // Paper router пока поддерживает только MARKET IOC.
        // LIMIT / POST_ONLY — для MM; когда MM переедет на router, добавим.
        if (req.type != OrderType::MARKET || req.tif != TimeInForce::IOC) {
            OrderUpdate u;
            u.client_order_id = req.client_order_id;
            u.venue           = req.venue;
            u.symbol          = req.symbol;
            u.order_qty       = req.qty;
            u.status          = OrderStatus::REJECTED;
            u.reject_reason   = "PAPER_UNSUPPORTED_ORDER_TYPE";
            u.recv_ts_ms      = now_ms();
            u.exchange_ts_ms  = u.recv_ts_ms;
            if (on_update_) on_update_(u);
            return;
        }

        const double order_size_usd = req.qty * req.sim_bbo_px;
        const int    direction      = (req.side == Side::BUY) ? +1 : -1;

        auto fill = model_taker_execution(
                req.sim_bbo_px,
                req.sim_top_liq_usd,
                order_size_usd,
                direction,
                req.sim_base_slippage_bps,
                req.sim_max_fill_multiplier,
                req.sim_reject_prob,
                rng_);

        // Применяем latency penalty (только exit; для entry = 0)
        if (!fill.rejected && req.sim_latency_penalty_bps > 0.0) {
            if (req.side == Side::SELL) {
                fill.fill_px *= (1.0 - req.sim_latency_penalty_bps / 10000.0);
            } else {
                fill.fill_px *= (1.0 + req.sim_latency_penalty_bps / 10000.0);
            }
            fill.slippage_bps += req.sim_latency_penalty_bps;
        }

        OrderUpdate u;
        u.client_order_id   = req.client_order_id;
        u.exchange_order_id = "paper_" + req.client_order_id;
        u.venue             = req.venue;
        u.symbol            = req.symbol;
        u.order_qty         = req.qty;
        u.recv_ts_ms        = now_ms();
        u.exchange_ts_ms    = u.recv_ts_ms;

        if (fill.rejected) {
            u.status        = OrderStatus::REJECTED;
            u.reject_reason = fill.reject_reason;
        } else {
            u.cum_fill_qty    = req.qty * fill.fill_ratio;
            u.avg_fill_px     = fill.fill_px;
            u.last_fill_qty   = u.cum_fill_qty;
            u.last_fill_price = fill.fill_px;
            u.status = (fill.fill_ratio >= 0.9999)
                       ? OrderStatus::FILLED
                       : OrderStatus::PARTIAL;
        }

        if (on_update_) {
            on_update_(u);
        }
    }

} // namespace arb