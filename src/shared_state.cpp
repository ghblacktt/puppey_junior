#include "shared_state.h"
#include <iostream>

namespace arb {

    void load_db_blacklist(pqxx::connection& conn, SharedMarketKnowledge& shared) {
        try {
            pqxx::work txn(conn);
            auto r = txn.exec("SELECT symbol FROM mm_arb_symbol_blacklist");
            std::lock_guard lk(shared.mtx);
            for (auto row : r) {
                shared.db_blacklist.insert(row["symbol"].as<std::string>());
            }
            txn.commit();
            std::cout << "[SHARED] blacklist loaded: " << shared.db_blacklist.size() << "\n";
        } catch (const std::exception& e) {
            std::cerr << "[SHARED] load_db_blacklist failed: " << e.what() << "\n";
        }
    }

    void load_slippage_profiles(pqxx::connection& conn, ArbConfig& cfg) {
        try {
            pqxx::work txn(conn);
            auto r = txn.exec(
                    "SELECT symbol, "
                    "       ROUND(AVG(GREATEST(0.0, (spread_at_detect - spread_at_exec) - fee_bps))::numeric, 2) AS avg_slip "
                    "FROM mm_arb_paper_execution "
                    "WHERE filled = true AND created_at > NOW() - INTERVAL '24 hours' "
                    "GROUP BY symbol");
            for (auto row : r) {
                std::string sym = row["symbol"].as<std::string>();
                double slip = cfg.default_slippage_bps;
                if (!row["avg_slip"].is_null()) slip = row["avg_slip"].as<double>();
                cfg.symbol_slippage_profile[sym] = slip;
            }
            txn.commit();
            std::cout << "[SHARED] slippage profiles loaded: "
                      << cfg.symbol_slippage_profile.size() << "\n";
        } catch (const std::exception& e) {
            std::cerr << "[SHARED] load_slippage_profiles failed: " << e.what() << "\n";
        }
    }

} // namespace arb