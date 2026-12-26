#pragma once
#include <boost/asio.hpp>
#include <memory>
#include <random>
#include "i_order_router.h"

namespace arb {

// ════════════════════════════════════════════════════════════════════
// PaperOrderRouter — симулятор исполнения за интерфейсом IOrderRouter.
//
// Внутри:
//   - model_taker_execution (перенесённый из arb_paper_executor.cpp)
//   - lognormal latency (нет — для paper ~1 итерация event loop)
//   - reject / partial fill / slippage — как раньше
//
// Стратегия не знает, что за router. Paper и Live используют IOrderRouter.
// Поведение 1:1 с прежним прямым вызовом model_taker_execution.
// ════════════════════════════════════════════════════════════════════
    class PaperOrderRouter : public IOrderRouter {
    public:
        explicit PaperOrderRouter(boost::asio::io_context& ioc);

        // IOrderRouter
        void submit(const OrderRequest& req) override;
        void cancel(const std::string& client_order_id) override;
        void set_on_update(OrderUpdateCb cb) override;
        void reconcile_open_orders() override { /* no-op для paper */ }

    private:
        void process_submit(const OrderRequest& req);

        boost::asio::io_context& ioc_;
        OrderUpdateCb             on_update_;
        std::mt19937              rng_;
    };

} // namespace arb