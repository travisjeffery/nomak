/*
 * Hardware-accelerated Castagnoli CRC-32C (polynomial 0x82f63b78, reflected)
 * with runtime CPU feature detection.
 *
 * Returns the 32-bit CRC zero-extended to int64_t (0..=0xFFFFFFFF), or -1 if
 * no hardware CRC-32C instruction is supported on the current CPU so callers
 * can fall back to pure-Blood std.hash.crc32c.
 */

#include <stddef.h>
#include <stdint.h>
#include <string.h>

#if (defined(__x86_64__) || defined(_M_X64)) && (defined(__GNUC__) || defined(__clang__))

/* Precomputed GF(2) CRC-32C zero-extension matrices (reflected poly 0x82f63b78). */
static const uint32_t nomak_crc32c_shift_256[32] = {
    0xdcb17aa4u, 0xbc8e83b9u, 0x7cf17183u, 0xf9e2e306u,
    0xf629b0fdu, 0xe9bf170bu, 0xd69258e7u, 0xa8c8c73fu,
    0x547df88fu, 0xa8fbf11eu, 0x541b94cdu, 0xa837299au,
    0x558225c5u, 0xab044b8au, 0x53e4e1e5u, 0xa7c9c3cau,
    0x4a7ff165u, 0x94ffe2cau, 0x2c13b365u, 0x582766cau,
    0xb04ecd94u, 0x6571edd9u, 0xcae3dbb2u, 0x902bc195u,
    0x25bbf5dbu, 0x4b77ebb6u, 0x96efd76cu, 0x2833d829u,
    0x5067b052u, 0xa0cf60a4u, 0x4472b7b9u, 0x88e56f72u,
};

static const uint32_t nomak_crc32c_shift_1024[32] = {
    0xfe314258u, 0xf98ef241u, 0xf6f19273u, 0xe80f5217u,
    0xd5f2d2dfu, 0xae09d34fu, 0x59ffd06fu, 0xb3ffa0deu,
    0x6213374du, 0xc4266e9au, 0x8da0abc5u, 0x1ead217bu,
    0x3d5a42f6u, 0x7ab485ecu, 0xf5690bd8u, 0xef3e6141u,
    0xdb90b473u, 0xb2cd1e17u, 0x60764adfu, 0xc0ec95beu,
    0x84355d8du, 0x0d86cdebu, 0x1b0d9bd6u, 0x361b37acu,
    0x6c366f58u, 0xd86cdeb0u, 0xb535cb91u, 0x6f87e1d3u,
    0xdf0fc3a6u, 0xbbf3f1bdu, 0x720b958bu, 0xe4172b16u,
};

static inline uint32_t nomak_gf2_mul(const uint32_t *mat, uint32_t vec) {
    uint32_t sum = 0u;
    while (vec) {
        if (vec & 1u) {
            sum ^= *mat;
        }
        vec >>= 1;
        mat++;
    }
    return sum;
}

__attribute__((target("sse4.2")))
static uint32_t nomak_crc32c_sse42(const uint8_t *buf, size_t len) {
    uint64_t c0 = ~0ULL;

    while (len >= 3072) {
        uint64_t c1 = 0u;
        uint64_t c2 = 0u;
        const uint8_t *p0 = buf;
        const uint8_t *p1 = buf + 1024;
        const uint8_t *p2 = buf + 2048;
        for (size_t i = 0; i < 1024; i += 8) {
            uint64_t v0, v1, v2;
            memcpy(&v0, p0 + i, 8);
            memcpy(&v1, p1 + i, 8);
            memcpy(&v2, p2 + i, 8);
            c0 = __builtin_ia32_crc32di(c0, v0);
            c1 = __builtin_ia32_crc32di(c1, v1);
            c2 = __builtin_ia32_crc32di(c2, v2);
        }
        uint32_t t0 = nomak_gf2_mul(nomak_crc32c_shift_1024, (uint32_t)c0) ^ (uint32_t)c1;
        c0 = (uint64_t)(nomak_gf2_mul(nomak_crc32c_shift_1024, t0) ^ (uint32_t)c2);
        buf += 3072;
        len -= 3072;
    }

    while (len >= 768) {
        uint64_t c1 = 0u;
        uint64_t c2 = 0u;
        const uint8_t *p0 = buf;
        const uint8_t *p1 = buf + 256;
        const uint8_t *p2 = buf + 512;
        for (size_t i = 0; i < 256; i += 8) {
            uint64_t v0, v1, v2;
            memcpy(&v0, p0 + i, 8);
            memcpy(&v1, p1 + i, 8);
            memcpy(&v2, p2 + i, 8);
            c0 = __builtin_ia32_crc32di(c0, v0);
            c1 = __builtin_ia32_crc32di(c1, v1);
            c2 = __builtin_ia32_crc32di(c2, v2);
        }
        uint32_t t0 = nomak_gf2_mul(nomak_crc32c_shift_256, (uint32_t)c0) ^ (uint32_t)c1;
        c0 = (uint64_t)(nomak_gf2_mul(nomak_crc32c_shift_256, t0) ^ (uint32_t)c2);
        buf += 768;
        len -= 768;
    }

    while (len >= 8) {
        uint64_t v;
        memcpy(&v, buf, 8);
        c0 = __builtin_ia32_crc32di(c0, v);
        buf += 8;
        len -= 8;
    }

    uint32_t c32 = (uint32_t)c0;
    while (len > 0) {
        c32 = __builtin_ia32_crc32qi(c32, *buf++);
        len--;
    }
    return ~c32;
}

static int nomak_crc32c_sse42_supported(void) {
    static int cached = -1;
    int v = __atomic_load_n(&cached, __ATOMIC_RELAXED);
    if (v < 0) {
        v = __builtin_cpu_supports("sse4.2") ? 1 : 0;
        __atomic_store_n(&cached, v, __ATOMIC_RELAXED);
    }
    return v;
}

int64_t nomak_crc32c_u32(const uint8_t *buf, size_t len) {
    if (!nomak_crc32c_sse42_supported()) {
        return -1;
    }
    if (len == 0) {
        return 0;
    }
    return (int64_t)(uint64_t)nomak_crc32c_sse42(buf, len);
}

#elif defined(__aarch64__) && defined(__ARM_FEATURE_CRC32)
#include <arm_acle.h>

int64_t nomak_crc32c_u32(const uint8_t *buf, size_t len) {
    uint32_t crc = ~0u;
    while (len >= 8) {
        uint64_t v;
        memcpy(&v, buf, 8);
        crc = __crc32cd(crc, v);
        buf += 8;
        len -= 8;
    }
    while (len > 0) {
        crc = __crc32cb(crc, *buf++);
        len--;
    }
    return (int64_t)(uint64_t)(~crc);
}

#else

int64_t nomak_crc32c_u32(const uint8_t *buf, size_t len) {
    (void)buf;
    (void)len;
    return -1;
}

#endif
