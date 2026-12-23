#include "okx_api_client.h"
#include "okx_utils.h"
#include <simdjson.h>
#include <curl/curl.h>
#include <iostream>
#include <sstream>
#include <iomanip>

static size_t curl_write_cb(void* ptr, size_t size, size_t nmemb, void* userdata) {
    auto* out = static_cast<std::string*>(userdata);
    out->append(static_cast<char*>(ptr), size * nmemb);
    return size * nmemb;
}

OKXApiClient::OKXApiClient(const std::string& api_key,
                           const std::string& api_secret,
                           const std::string& passphrase)
        : api_key_(api_key), api_secret_(api_secret), passphrase_(passphrase) {}

std::string OKXApiClient::iso_timestamp() {
    // OKX REST требует ISO 8601 с миллисекундами: 2020-12-08T09:08:57.715Z
    auto now = std::chrono::system_clock::now();
    auto ms = std::chrono::duration_cast<std::chrono::milliseconds>(
            now.time_since_epoch()) % 1000;
    auto t = std::chrono::system_clock::to_time_t(now);
    std::tm tm{};
    gmtime_r(&t, &tm);
    char buf[64];
    std::strftime(buf, sizeof(buf), "%Y-%m-%dT%H:%M:%S", &tm);
    char ms_buf[8];
    std::snprintf(ms_buf, sizeof(ms_buf), ".%03dZ", static_cast<int>(ms.count()));
    return std::string(buf) + ms_buf;
}

std::string OKXApiClient::sign(const std::string& ts,
                               const std::string& method,
                               const std::string& path,
                               const std::string& body) {
    std::string prehash = ts + method + path + body;
    unsigned char digest[EVP_MAX_MD_SIZE];
    unsigned int digest_len = 0;
    HMAC(EVP_sha256(),
         api_secret_.c_str(), static_cast<int>(api_secret_.size()),
         reinterpret_cast<const unsigned char*>(prehash.c_str()),
         prehash.size(), digest, &digest_len);
    return okx::base64_encode(digest, static_cast<int>(digest_len));
}

std::string OKXApiClient::send_request(const std::string& method,
                                       const std::string& path,
                                       const std::string& query,
                                       const std::string& body,
                                       bool authenticated) {
    std::lock_guard<std::mutex> lk(io_mutex_);
    CURL* curl = curl_easy_init();
    if (!curl) return "";

    std::string url = "https://" + host_ + path;
    if (!query.empty()) url += "?" + query;

    std::string timestamp = iso_timestamp();
    std::string request_path = path;
    if (!query.empty()) request_path += "?" + query;

    std::string sign_str = sign(timestamp, method, request_path, body);

    struct curl_slist* headers = nullptr;
    headers = curl_slist_append(headers, "Content-Type: application/json");
    if (authenticated) {
        headers = curl_slist_append(headers, ("OK-ACCESS-KEY: " + api_key_).c_str());
        headers = curl_slist_append(headers, ("OK-ACCESS-SIGN: " + sign_str).c_str());
        headers = curl_slist_append(headers, ("OK-ACCESS-TIMESTAMP: " + timestamp).c_str());
        headers = curl_slist_append(headers, ("OK-ACCESS-PASSPHRASE: " + passphrase_).c_str());
    }

    std::string response;
    curl_easy_setopt(curl, CURLOPT_URL, url.c_str());
    curl_easy_setopt(curl, CURLOPT_WRITEFUNCTION, curl_write_cb);
    curl_easy_setopt(curl, CURLOPT_WRITEDATA, &response);
    curl_easy_setopt(curl, CURLOPT_TIMEOUT, 15L);
    curl_easy_setopt(curl, CURLOPT_CONNECTTIMEOUT, 5L);
    curl_easy_setopt(curl, CURLOPT_HTTPHEADER, headers);
    curl_easy_setopt(curl, CURLOPT_IPRESOLVE, CURL_IPRESOLVE_V4);
    if (method == "POST") {
        curl_easy_setopt(curl, CURLOPT_POST, 1L);
        curl_easy_setopt(curl, CURLOPT_POSTFIELDS, body.c_str());
    }

    CURLcode res = curl_easy_perform(curl);
    if (res != CURLE_OK) {
        std::cerr << "[OKX-REST] curl error: " << curl_easy_strerror(res) << "\n";
        response.clear();
    }
    curl_slist_free_all(headers);
    curl_easy_cleanup(curl);
    return response;
}

OKXApiClient::InstrumentInfo OKXApiClient::get_instrument(const std::string& inst_id) {
    InstrumentInfo info;
    std::string resp = send_request("GET", "/api/v5/public/instruments",
                                    "instType=SWAP&instId=" + inst_id,
                                    "", false);
    if (resp.empty()) return info;

    simdjson::dom::parser parser;
    auto r = parser.parse(resp);
    if (r.error()) return info;

    simdjson::dom::array arr;
    if (r.value()["data"].get_array().get(arr) != simdjson::SUCCESS || arr.size() == 0)
        return info;

    auto item = arr.at(0);
    std::string_view s;
    if (item["tickSz"].get_string().get(s) == simdjson::SUCCESS)
        info.tick_size = std::strtod(s.data(), nullptr);
    if (item["lotSz"].get_string().get(s) == simdjson::SUCCESS)
        info.lot_size = std::strtod(s.data(), nullptr);
    if (item["minSz"].get_string().get(s) == simdjson::SUCCESS)
        info.min_size = std::strtod(s.data(), nullptr);
    if (item["ctVal"].get_string().get(s) == simdjson::SUCCESS)
        info.ct_val = std::strtod(s.data(), nullptr);
    if (item["ctValCcy"].get_string().get(s) == simdjson::SUCCESS)
        info.ct_val_ccy = std::string(s);
    if (item["state"].get_string().get(s) == simdjson::SUCCESS)
        info.state = std::string(s);

    info.is_valid = info.tick_size > 0 && info.lot_size > 0 && info.ct_val > 0;
    return info;
}

OKXApiClient::PositionInfo OKXApiClient::get_position(const std::string& inst_id) {
    PositionInfo info;
    info.inst_id = inst_id;
    std::string resp = send_request("GET", "/api/v5/account/positions",
                                    "instId=" + inst_id, "", true);
    if (resp.empty()) return info;

    simdjson::dom::parser parser;
    auto r = parser.parse(resp);
    if (r.error()) return info;

    simdjson::dom::array arr;
    if (r.value()["data"].get_array().get(arr) != simdjson::SUCCESS || arr.size() == 0)
        return info;

    auto item = arr.at(0);
    std::string_view s;
    if (item["posSide"].get_string().get(s) == simdjson::SUCCESS)
        info.side = std::string(s);
    if (item["pos"].get_string().get(s) == simdjson::SUCCESS)
        info.size = std::strtod(s.data(), nullptr);
    if (item["avgPx"].get_string().get(s) == simdjson::SUCCESS)
        info.avg_price = std::strtod(s.data(), nullptr);
    if (item["upl"].get_string().get(s) == simdjson::SUCCESS)
        info.unrealized_pnl = std::strtod(s.data(), nullptr);

    info.is_valid = info.size > 0;
    return info;
}