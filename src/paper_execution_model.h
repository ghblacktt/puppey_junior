// paper_execution_model.h
#pragma once
#include <algorithm>
#include <cmath>
#include <random>
#include <string>

namespace arb {

    struct ExecutionFill {
        bool        rejected     = false;
        std::string reject_reason;
        double      fill_ratio   = 1.0;
        double      slippage_bps = 0.0;
        double      fill_px      = 0.0;
    };

// Общая taker-model: используется PaperOrderRouter (directional/spread)
// и ArbPaperExecutor (MM, пока не мигрирован).
    inline ExecutionFill model_taker_execution(
            double bbo_px,
            double top_liq_usd,
            double order_size_usd,
            int direction,
            double base_slippage_bps,
            double max_fill_multiplier,
            double reject_prob,
            std::mt19937& rng) {

        ExecutionFill out;

        if (bbo_px <= 0.0 || top_liq_usd <= 0.0 || order_size_usd <= 0.0) {
            out.rejected = true;
            out.reject_reason = "INVALID_PARAMS";
            return out;
        }

        std::uniform_real_distribution<double> coin(0.0, 1.0);
        if (coin(rng) < reject_prob) {
            out.rejected = true;
            out.reject_reason = "REJECTED_BY_EXCHANGE";
            return out;
        }

        double max_fillable_usd = top_liq_usd * max_fill_multiplier;
        out.fill_ratio = (order_size_usd > max_fillable_usd)
                         ? max_fillable_usd / order_size_usd
                         : 1.0;

        double effective_size_usd = order_size_usd * out.fill_ratio;
        double size_ratio = effective_size_usd / std::max(top_liq_usd, 1.0);
        out.slippage_bps = std::min(15.0, base_slippage_bps * std::sqrt(size_ratio));

        if (direction > 0) {
            out.fill_px = bbo_px * (1.0 + out.slippage_bps / 10000.0);
        } else {
            out.fill_px = bbo_px * (1.0 - out.slippage_bps / 10000.0);
        }
        return out;
    }

} // namespace arb