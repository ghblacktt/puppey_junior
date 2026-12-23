#pragma once
#include <string>
#include <vector>

class HtxApiClient {
public:
    explicit HtxApiClient(const std::string& base_url = "https://api.hbdm.com");

    // Список USDT-M perpetual swap контрактов в формате "BTC-USDT"
    std::vector<std::string> get_swap_contracts();

private:
    std::string base_url_;
};