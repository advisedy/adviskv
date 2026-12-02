#pragma once

#include <cstdlib>
#include <cstring>
#include <fcntl.h>
#include <string>

#include <unistd.h>

namespace adviskv::testhook {

inline bool crash_point_enabled(const char* name) {
#ifdef ADVISKV_ENABLE_CRASH_TEST
    if (!name) return false;
    const char* target = std::getenv("ADVISKV_ENABLE_CRASH_POINT");
    return target != nullptr && std::strcmp(name, target) == 0;
#else
    (void)name;
    return false;
#endif
}

// 只对指定 key 生效的一次性崩溃点：先用 O_EXCL 抢占标记文件，谁抢到谁崩。
// 进程重启后标记还在，同一轮故障注入不会把重试也一起打挂。
inline bool crash_point_on_key(const char* name, const std::string& key) {
#ifdef ADVISKV_ENABLE_CRASH_TEST
    if (!crash_point_enabled(name)) {
        return false;
    }
    const char* expected = std::getenv("ADVISKV_CRASH_KEY");
    if (expected == nullptr || key != expected) {
        return false;
    }
    const char* marker = std::getenv("ADVISKV_CRASH_MARKER");
    if (marker == nullptr || *marker == '\0') {
        ::_exit(137);
    }
    const int fd = ::open(marker, O_CREAT | O_EXCL | O_WRONLY, 0600);
    if (fd < 0) {
        return false;
    }
    ::close(fd);
    ::_exit(137);
#else
    (void)name;
    (void)key;
#endif
    return false;
}

inline void crash_point(const char* name) {
#ifdef ADVISKV_ENABLE_CRASH_TEST
    if (!name) {
        return;
    }
    if (crash_point_enabled(name)) {
        ::_exit(137);
    }
#else
    (void)name;
#endif
}

}  // namespace adviskv::testhook