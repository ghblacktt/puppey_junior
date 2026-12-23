#pragma once
#include <string>
#include <vector>
#include <optional>

class BingxApiClient {
public:
    BingxApiClient(const std::string& api_key,
                   const std::string& api_secret,
                   const std::string& base_url = "https://open-api.bingx.com");

    // ─── Public ───
    std::vector<std::string> get_swap_symbols();

    // ─── ListenKey (private WS auth) ───
    std::optional<std::string> generate_listen_key();          // POST
    bool extend_listen_key(const std::string& key);            // PUT
    bool delete_listen_key(const std::string& key);            // DELETE

    // ─── Trading (real) ───
    struct OrderResult {
        bool        ok = false;
        std::string order_id;
        std::string error_msg;
    };
    OrderResult place_market_order(const std::string& symbol,   // "BTC-USDT"
                                   const std::string& side,     // "BUY" / "SELL"
                                   const std::string& position_side, // "LONG"/"SHORT"/"BOTH"
                                   double quantity);

    bool cancel_order(const std::string& symbol, const std::string& order_id);

private:
    std::string signed_query(const std::string& params_no_sign);
    std::string http_request(const std::string& method,
                             const std::string& path,
                             const std::string& query = "");

    std::string api_key_;
    std::string api_secret_;
    std::string base_url_;
};