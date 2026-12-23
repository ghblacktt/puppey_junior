#pragma once
#include <string>
#include <mutex>
#include <memory>

class OKXApiClient {
public:
    struct InstrumentInfo {
        double tick_size = 0.0;   // tickSz
        double lot_size  = 0.0;   // lotSz (шаг контрактов)
        double min_size  = 0.0;   // minSz
        double ct_val    = 0.0;   // ctVal (размер контракта)
        std::string ct_val_ccy;
        std::string state;        // live
        bool is_valid = false;
    };

    struct PositionInfo {
        std::string inst_id;
        std::string side;         // long | short | ""
        double size = 0.0;        // в контрактах
        double avg_price = 0.0;
        double unrealized_pnl = 0.0;
        bool is_valid = false;
    };

    OKXApiClient(const std::string& api_key,
                 const std::string& api_secret,
                 const std::string& passphrase);

    InstrumentInfo get_instrument(const std::string& inst_id);
    PositionInfo get_position(const std::string& inst_id);

    int last_ret_code() const { return last_ret_code_; }
    std::string last_ret_msg() const { return last_ret_msg_; }

private:
    std::string send_request(const std::string& method,
                             const std::string& path,
                             const std::string& query,
                             const std::string& body,
                             bool authenticated);
    std::string iso_timestamp();
    std::string sign(const std::string& ts, const std::string& method,
                     const std::string& path, const std::string& body);

    std::string api_key_, api_secret_, passphrase_;
    std::string host_ = "www.okx.com";
    std::mutex io_mutex_;
    int last_ret_code_ = 0;
    std::string last_ret_msg_;
};