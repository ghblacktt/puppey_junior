#pragma once
#include <boost/asio.hpp>
#include <memory>
#include <mutex>
#include <unordered_map>
#include <atomic>
#include "i_order_router.h"
#include "arb_config.h"

class OKXWsClient;
class OKXApiClient;
class BybitPrivateWSClient;
class BybitTradeWSClient;
class BybitApiClient;

namespace arb {

    class LiveOrderRouter : public IOrderRouter {
    public:
        LiveOrderRouter(boost::asio::io_context& ioc, const ArbConfig& cfg);
        ~LiveOrderRouter();

        void submit(const OrderRequest& req) override;
        void cancel(const std::string& client_order_id) override;
        void set_on_update(OrderUpdateCb cb) override;
        void reconcile_open_orders() override;

        // ── Attach ──
        void attach_bybit(std::shared_ptr<BybitPrivateWSClient> ws_private,
                          std::shared_ptr<BybitTradeWSClient>   ws_trade,
                          std::shared_ptr<BybitApiClient>      api);

        // ── WS callbacks (вызываются из main.cpp) ──
        void on_bybit_ws_order(const std::string& symbol,
                               const std::string& order_id,
                               const std::string& order_link_id,
                               const std::string& side,
                               const std::string& order_status,
                               double qty, double cum_exec_qty, double avg_px);
        void on_bybit_ws_execution(const std::string& symbol,
                                   const std::string& order_id,
                                   const std::string& order_link_id,
                                   const std::string& side,
                                   const std::string& exec_id,
                                   double exec_px, double exec_qty,
                                   double exec_fee, const std::string& exec_type,
                                   bool is_maker, uint64_t exec_time);
        void on_bybit_trade_ack(const std::string& req_id,
                                int ret_code, const std::string& ret_msg,
                                const std::string& order_id,
                                const std::string& order_link_id);

    private:
        struct PendingOrder {
            std::string symbol;        // "BTCUSDT"
            std::string venue;
            std::string venue_symbol;  // для Bybit = symbol
            double      qty_coins = 0.0;
            double      price     = 0.0;
            OrderType   type      = OrderType::MARKET;
            Side        side      = Side::BUY;
            std::string strategy_tag;
            int64_t     ref_id = 0;
            uint64_t    submit_ts_ms = 0;
            std::string exchange_order_id;
            double      cum_fill_qty = 0.0;
            double      last_emit_cum = 0.0;
        };

        std::string make_cid(const std::string& tag);

        void submit_bybit(const OrderRequest& req, PendingOrder ctx);
        void emit(const OrderUpdate& u);

        boost::asio::io_context& ioc_;
        const ArbConfig&         cfg_;
        OrderUpdateCb            on_update_;

        std::unique_ptr<boost::asio::thread_pool> rest_pool_;

        std::mutex                                    pending_mtx_;
        std::unordered_map<std::string, PendingOrder> pending_;
        std::unordered_map<std::string, std::string>  oid_to_cid_;

        std::atomic<uint64_t> next_cid_seq_{1};

        // Bybit
        std::shared_ptr<BybitPrivateWSClient> bybit_ws_private_;
        std::shared_ptr<BybitTradeWSClient>   bybit_ws_trade_;
        std::shared_ptr<BybitApiClient>       bybit_api_;

        // OKX (для будущего)
        std::shared_ptr<OKXWsClient>  okx_ws_;
        std::shared_ptr<OKXApiClient> okx_api_;
    };

} // namespace arb