#include "bingx_api_client.h"
#include <simdjson.h>
#include <openssl/hmac.h>
#include <openssl/evp.h>
#include <iostream>
#include <sstream>
#include <iomanip>
#include <cstdio>
#include <array>
#include <chrono>
#include <algorithm>

static uint64_t now_ms() {
    return std::chrono::duration_cast<std::chrono::milliseconds>(
            std::chrono::system_clock::now().time_since_epoch()).count();
}

static std::string curl_request(const std::string& method,
                                const std::string& url,
                                const std::vector<std::string>& headers,
                                const std::string& body = "") {
    std::string cmd = "curl -sS -L --compressed --max-time 10 -X " + method;
    for (const auto& h : headers)
        cmd += " -H '" + h + "'";
    if (!body.empty())
        cmd += " -d '" + body + "'";
    cmd += " '" + url + "' 2>/dev/null";

    FILE* pipe = popen(cmd.c_str(), "r");
    if (!pipe) return "";
    std::array<char, 8192> buf;
    std::string out;
    while (fgets(buf.data(), buf.size(), pipe)) out += buf.data();
    pclose(pipe);
    return out;
}

BingxApiClient::BingxApiClient(const std::string& api_key,
                               const std::string& api_secret,
                               const std::string& base_url)
        : api_key_(api_key), api_secret_(api_secret), base_url_(base_url) {}

// ═══ Подпись: HMAC-SHA256 от строки параметров, hex lowercase ═══
std::string BingxApiClient::signed_query(const std::string& params_no_sign) {
    unsigned char digest[EVP_MAX_MD_SIZE];
    unsigned int digest_len = 0;
    HMAC(EVP_sha256(),
         api_secret_.data(), static_cast<int>(api_secret_.size()),
         reinterpret_cast<const unsigned char*>(params_no_sign.data()),
         params_no_sign.size(),
         digest, &digest_len);

    std::ostringstream oss;
    for (unsigned int i = 0; i < digest_len; ++i)
        oss << std::hex << std::setw(2) << std::setfill('0') << (int)digest[i];
    return oss.str();
}

std::string BingxApiClient::http_request(const std::string& method,
                                         const std::string& path,
                                         const std::string& query) {
    // BingX: GET/POST/PUT/DELETE — параметры в query string.
    // Для POST с телом — используем query string (BingX принимает оба).
    std::string full_query = query;
    if (!full_query.empty()) full_query += "&";
    full_query += "timestamp=" + std::to_string(now_ms());
    full_query += "&recvWindow=5000";

    std::string signature = signed_query(full_query);
    std::string url = base_url_ + path + "?" + full_query + "&signature=" + signature;

    std::vector<std::string> headers = {
            "X-BX-APIKEY: " + api_key_,
            "Content-Type: application/json"
    };
    return curl_request(method, url, headers);
}

// ═══ Public ═══
std::vector<std::string> BingxApiClient::get_swap_symbols() {
    std::vector<std::string> out;
    std::string url = base_url_ + "/openApi/swap/v2/quote/contracts";
    std::string resp = curl_request("GET", url, {});
    if (resp.empty()) return out;

    simdjson::dom::parser parser;
    auto doc = parser.parse(resp);
    if (doc.error()) return out;

    simdjson::dom::array arr;
    if (doc["data"].get_array().get(arr) != simdjson::SUCCESS) return out;

    for (auto item : arr) {
        std::string_view sym;
        if (item["symbol"].get_string().get(sym) != simdjson::SUCCESS) continue;
        std::string_view ct;
        if (item["contractType"].get_string().get(ct) == simdjson::SUCCESS) {
            if (ct != "PERPETUAL") continue;
        }
        std::string_view st;
        if (item["status"].get_string().get(st) == simdjson::SUCCESS) {
            if (st != "TRADING") continue;
        }
        out.emplace_back(sym);   // "BTC-USDT"
    }
    return out;
}

// ═══ ListenKey ═══
std::optional<std::string> BingxApiClient::generate_listen_key() {
    std::string resp = http_request("POST", "/openApi/user/auth/userDataStream");
    if (resp.empty()) return std::nullopt;

    simdjson::dom::parser parser;
    auto doc = parser.parse(resp);
    if (doc.error()) return std::nullopt;

    std::string_view key;
    if (doc["listenKey"].get_string().get(key) == simdjson::SUCCESS)
        return std::string(key);
    // fallback: { "data": { "listenKey": "..." } }
    if (doc["data"]["listenKey"].get_string().get(key) == simdjson::SUCCESS)
        return std::string(key);
    return std::nullopt;
}

bool BingxApiClient::extend_listen_key(const std::string& key) {
    std::string resp = http_request("PUT", "/openApi/user/auth/userDataStream",
                                    "listenKey=" + key);
    // 200/204 — успех (пустой data)
    return resp.find("\"code\":0") != std::string::npos ||
           resp.find("\"code\":200") != std::string::npos ||
           resp.empty();   // 204 No Content
}

bool BingxApiClient::delete_listen_key(const std::string& key) {
    std::string resp = http_request("DELETE", "/openApi/user/auth/userDataStream",
                                    "listenKey=" + key);
    return resp.find("\"code\":0") != std::string::npos || resp.empty();
}

// ═══ Trading ═══
BingxApiClient::OrderResult
BingxApiClient::place_market_order(const std::string& symbol,
                                   const std::string& side,
                                   const std::string& position_side,
                                   double quantity) {
    OrderResult r;
    std::ostringstream q;
    q << "symbol=" << symbol
      << "&side=" << side
      << "&positionSide=" << position_side
      << "&type=MARKET"
      << "&quantity=" << quantity;
    std::string resp = http_request("POST", "/openApi/swap/v2/trade/order", q.str());
    if (resp.empty()) { r.error_msg = "empty response"; return r; }

    simdjson::dom::parser parser;
    auto doc = parser.parse(resp);
    if (doc.error()) { r.error_msg = "parse error"; return r; }

    int64_t code = -1;
    if (doc["code"].get_int64().get(code) != simdjson::SUCCESS) {
        r.error_msg = "no code"; return r;
    }
    if (code != 0) {
        std::string_view msg;
        doc["msg"].get_string().get(msg);
        r.error_msg = std::string(msg);
        return r;
    }
    std::string_view oid;
    if (doc["data"]["order"]["orderId"].get_string().get(oid) == simdjson::SUCCESS)
        r.order_id = std::string(oid);
    else if (doc["data"]["orderId"].get_string().get(oid) == simdjson::SUCCESS)
        r.order_id = std::string(oid);
    r.ok = true;
    return r;
}

bool BingxApiClient::cancel_order(const std::string& symbol, const std::string& order_id) {
    std::string q = "symbol=" + symbol + "&orderId=" + order_id;
    std::string resp = http_request("DELETE", "/openApi/swap/v2/trade/order", q);
    return resp.find("\"code\":0") != std::string::npos;
}