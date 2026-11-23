#pragma once

#include <memory>
#include <string>

#include "common/constants.h"
#include "common/define.h"
#include "spdlog/logger.h"
#include "spdlog/spdlog.h"

namespace adviskv {

struct LogConfig {
    std::string logger_name;
    std::string log_dir;
    std::string log_filename;
    std::string log_level;
    bool log_to_console{K_DEFAULT_LOG_TO_CONSOLE};
    bool log_to_file{K_DEFAULT_LOG_TO_FILE};
};

class Logger {
public:
    void init(const LogConfig& config);

    static Logger& get_instance() {
        static Logger instance;
        return instance;
    }

    std::shared_ptr<spdlog::logger> get_logger();

    DISALLOW_COPY_AND_ASSIGN(Logger)

private:
    Logger() = default;
    std::shared_ptr<spdlog::logger> logger_{nullptr};
    bool init_flag_{false};
};

#define ADVISKV_LOG_AT(level, ...)                                                                                   \
    do {                                                                                                             \
        auto adviskv_logger_ = adviskv::Logger::get_instance().get_logger();                                         \
        if (adviskv_logger_->should_log(level)) {                                                                    \
            adviskv_logger_->log(spdlog::source_loc{__FILE__, __LINE__, SPDLOG_FUNCTION}, (level), __VA_ARGS__);     \
        }                                                                                                            \
    } while (false)

#define LOG_DEBUG(...) ADVISKV_LOG_AT(spdlog::level::debug, __VA_ARGS__)
#define LOG_INFO(...) ADVISKV_LOG_AT(spdlog::level::info, __VA_ARGS__)
#define LOG_WARN(...) ADVISKV_LOG_AT(spdlog::level::warn, __VA_ARGS__)
#define LOG_ERROR(...) ADVISKV_LOG_AT(spdlog::level::err, __VA_ARGS__)

}  // namespace adviskv
