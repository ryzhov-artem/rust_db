#ifndef RUSTDB_CRC32C_H
#define RUSTDB_CRC32C_H

#include <stddef.h>
#include <stdint.h>

uint32_t rustdb_crc32c_scalar(uint32_t seed, const uint8_t *data, size_t len);
uint32_t rustdb_crc32c_aarch64(uint32_t seed, const uint8_t *data, size_t len);

#endif
