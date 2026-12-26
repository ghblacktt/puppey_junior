#pragma once
#include <string>
#include <functional>
#include <cstdint>

namespace arb {

    enum class Side        { BUY, SELL };
    enum class OrderType   { MARKET, LIMIT };
    enum class TimeInForce { GTC, IOC, FOK, POST_ONLY };

    struct OrderRequest {
        // ═══ Universal ═══
        std::string symbol;
        std::string venue;
        Side        side    = Side::BUY;
        OrderType   type    = OrderType::MARKET;
        TimeInForce tif     = TimeInForce::IOC;
        double      qty     = 0.0;
        double      price   = 0.0;
        std::string client_order_id;
        std::string strategy_tag;      // "DIR_ENTRY" | "DIR_EXIT" | "SPREAD" | "MM"
        int64_t     ref_id  = 0;

        // ═══ Paper-sim hints (live игнорирует) ═══
        // Заполняет стратегия; используется ТОЛЬКО PaperOrderRouter
        // для model_taker_execution. LiveOrderRouter эти поля не читает.
        double   sim_bbo_px              = 0.0;   // цена, которую бьём (ask/BUY, bid/SELL)
        double   sim_top_liq_usd         = 0.0;
        double   sim_base_slippage_bps   = 0.0;
        double   sim_max_fill_multiplier = 1.0;
        double   sim_reject_prob         = 0.0;
        double   sim_latency_penalty_bps = 0.0;   // штраф к fill_px (exit latency)
        uint64_t sim_delay_ms            = 0;     // доп. задержка перед callback
    };

    enum class OrderStatus {
        ACK,        // биржа приняла
        PARTIAL,    // есть частичный fill
        FILLED,     // полностью
        CANCELED,
        REJECTED,
        EXPIRED,
        UNKNOWN,
    };

    struct OrderUpdate {
        std::string client_order_id;
        std::string exchange_order_id;
        std::string venue;
        std::string symbol;
        OrderStatus status = OrderStatus::UNKNOWN;

        double order_qty        = 0.0;
        double cum_fill_qty     = 0.0;   // накопительный
        double avg_fill_px      = 0.0;   // средний по всем fill'ам
        double last_fill_qty    = 0.0;   // сколько залилось в этом событии
        double last_fill_price  = 0.0;
        double fee_usd          = 0.0;

        std::string reject_code;         // exchange error code, если REJECTED
        std::string reject_reason;

        uint64_t exchange_ts_ms = 0;
        uint64_t recv_ts_ms     = 0;     // локальное время получения
        std::string raw_payload;         // для дебага (JSON)
    };

    using OrderUpdateCb = std::function<void(const OrderUpdate&)>;

// ════════════════════════════════════════════════════════════════════
// Абстракция исполнения. Paper и Live реализуют.
// Стратегия (StrategyCore) не знает, кто внутри.
// ВАЖНО: коллбэк on_update приходит в io_context (single-threaded),
// даже если private WS работает на отдельном потоке.
// ════════════════════════════════════════════════════════════════════
    class IOrderRouter {
    public:
        virtual ~IOrderRouter() = default;

        // Submit. Не блокирует. Результат придёт через on_update.
        virtual void submit(const OrderRequest& req) = 0;

        // Отмена по client_order_id. Если ордер уже filled — no-op.
        virtual void cancel(const std::string& client_order_id) = 0;

        // Регистрация коллбэка. Один на router.
        virtual void set_on_update(OrderUpdateCb cb) = 0;

        // Reconciliation — при старте/реконнекте запросить открытые ордера.
        virtual void reconcile_open_orders() = 0;
    };

} // namespace arb