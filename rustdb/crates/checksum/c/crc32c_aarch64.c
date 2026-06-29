#include "rustdb_crc32c.h"

#if defined(__aarch64__)
#include <arm_acle.h>
#include <string.h>

uint32_t rustdb_crc32c_aarch64(uint32_t seed, const uint8_t *data, size_t len) {
    uint32_t crc = ~seed;
    while (len >= 8) {
        uint64_t word;
        memcpy(&word, data, sizeof(word));
        crc = __crc32cd(crc, word);
        data += 8;
        len -= 8;
    }
    while (len >= 4) {
        uint32_t word;
        memcpy(&word, data, sizeof(word));
        crc = __crc32cw(crc, word);
        data += 4;
        len -= 4;
    }
    while (len > 0) {
        crc = __crc32cb(crc, *data);
        data += 1;
        len -= 1;
    }
    return ~crc;
}
#endif
