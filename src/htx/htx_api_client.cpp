#include "htx_api_client.h"
#include <simdjson.h>
#include <iostream>
#include <cstdio>
#include <array>

static std::string curl_get(const std::string& url, int timeout_sec = 15) {
    std::string cmd = "curl -sS -L --compressed --max-time "
                      + std::to_string(timeout_sec) + " '" + url + "' 2>/dev/null";
    FILE* pipe = popen(cmd.c_str(), "r");
    if (!pipe) return "";
    std::array<char, 8192> buf;
    std::string out;
    while (fgets(buf.data(), buf.size(), pipe)) out += buf.data();
    pclose(pipe);
    return out;
}

HtxApiClient::HtxApiClient(const std::string& base_url) : base_url_(base_url) {}

std::vector<std::string> HtxApiClient::get_swap_contracts() {
    std::vector<std::string> out;
    std::string url = base_url_ + "/linear-swap-api/v1/swap_contract_info";
    std::string resp = curl_get(url, 15);
    if (resp.empty()) {
        std::cerr << "[HtxApi] swap_contract_info: empty response\n";
        return out;
    }

    simdjson::dom::parser parser;
    auto doc = parser.parse(resp);
    if (doc.error()) {
        std::cerr << "[HtxApi] swap_contract_info: parse error\n";
        return out;
    }

    simdjson::dom::array data;
    if (doc["data"].get_array().get(data) != simdjson::SUCCESS) return out;

    for (auto item : data) {
        std::string_view code_sv;
        if (item["contract_code"].get_string().get(code_sv) != simdjson::SUCCESS) continue;

        std::string_view status_sv;
        item["contract_status"].get_string().get(status_sv);
        // contract_status = 1 (normal)
        if (status_sv != "1" && !status_sv.empty()) continue;

        out.emplace_back(code_sv); // "BTC-USDT"
    }

    std::cout << "[HtxApi] swap contracts: " << out.size() << "\n";
    return out;
}