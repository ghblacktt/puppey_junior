#pragma once
#include <thread>
#include <iostream>
#include <sys/resource.h>

#ifdef __APPLE__
#include <mach/mach.h>
#include <mach/thread_policy.h>
#include <pthread.h>
#endif

namespace thread_opt {

// Повышение приоритета потока (работает на macOS и Linux)
    inline void set_high_priority(std::thread& t, int priority = -10) {
        // priority: -20 (highest) to 19 (lowest), default = 0
        // Для отрицательных значений нужны права root (sudo)

        pthread_t thread = t.native_handle();

#ifdef __APPLE__
        // macOS: используем setpriority
        if (setpriority(PRIO_PROCESS, pthread_mach_thread_np(thread), priority) == 0) {
            std::cout << "[THREAD-OPT] Set priority " << priority << " for thread\n";
        } else {
            std::cerr << "[THREAD-OPT] Warning: Failed to set priority (need sudo for negative values)\n";
        }
#else
        // Linux: используем setpriority
    if (setpriority(PRIO_PROCESS, pthread_gettid_np(thread), priority) == 0) {
        std::cout << "[THREAD-OPT] Set priority " << priority << " for thread\n";
    } else {
        std::cerr << "[THREAD-OPT] Warning: Failed to set priority\n";
    }
#endif
    }

// Привязка к Performance cores (Apple Silicon специфика)
// На M1 Max: 8 ядер (6P + 2E или 8P в зависимости от конфигурации)
    inline void pin_to_performance_cores(std::thread& t, int core_hint = 0) {
#ifdef __APPLE__
        // На macOS используем thread affinity policy как "hint" для планировщика
        // Это не жесткая привязка, но планировщик будет предпочитать P-cores

        pthread_t thread = t.native_handle();
        thread_affinity_policy_data_t policy;
        policy.affinity_tag = core_hint + 1; // 1-based, 0 = no preference

        kern_return_t kr = thread_policy_set(
                pthread_mach_thread_np(thread),
                THREAD_AFFINITY_POLICY,
                (thread_policy_t)&policy,
                THREAD_AFFINITY_POLICY_COUNT
        );

        if (kr == KERN_SUCCESS) {
            std::cout << "[THREAD-OPT] Pinned thread to performance core hint " << core_hint << "\n";
        } else {
            std::cerr << "[THREAD-OPT] Warning: Failed to set thread affinity\n";
        }
#else
        // Linux: используем CPU affinity (жесткая привязка)
    cpu_set_t cpuset;
    CPU_ZERO(&cpuset);
    CPU_SET(core_hint, &cpuset);

    pthread_t thread = t.native_handle();
    if (pthread_setaffinity_np(thread, sizeof(cpu_set_t), &cpuset) == 0) {
        std::cout << "[THREAD-OPT] Pinned thread to CPU core " << core_hint << "\n";
    } else {
        std::cerr << "[THREAD-OPT] Warning: Failed to set CPU affinity\n";
    }
#endif
    }

// Комбинированная оптимизация: высокий приоритет + привязка к P-cores
    inline void optimize_for_hft(std::thread& t, int core_hint = 0) {
        set_high_priority(t, -10); // Высокий приоритет
        pin_to_performance_cores(t, core_hint); // Привязка к P-cores
    }

} // namespace thread_opt