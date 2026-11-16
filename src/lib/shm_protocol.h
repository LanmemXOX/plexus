/*
 * 文件：shm_protocol.h
 * 创建日期：2026-11-13
 * 功能：plexusd 全局共享内存布局与 topic 初始化控制协议。
 * 历史：首版引入固定 topic 区域，不允许分配后动态扩容。
 */
#ifndef PLEXUS_SHM_PROTOCOL_H
#define PLEXUS_SHM_PROTOCOL_H

#include "plexus/plexus.h"

#include <stdatomic.h>
#include <stddef.h>
#include <stdint.h>

#define PLX_SHM_PROTOCOL_MAGIC UINT32_C(0x504C5841)
#define PLX_SHM_PROTOCOL_VERSION 2u
#define PLX_SHM_MAX_SUBSCRIBERS 16u
#define PLX_SHM_MIN_SLOTS 2u
#define PLX_SHM_FRAME_CAPACITY (1u + PLX_MAX_TOPIC + PLX_MAX_PAYLOAD)

#define PLXD_OP_INIT_TOPIC 1u
#define PLXD_MAX_TOPICS 256u
#define PLXD_MAX_ARENA_BYTES UINT64_C(1073741824)
#define PLXD_CONTROL_TIMEOUT_SEC 3
#define PLXD_SHM_NAME_FORMAT "/plx-%lu-arena-v2"
#define PLXD_SOCKET_PATH_FORMAT "/tmp/plx-%lu-daemon-v2.sock"
#define PLXD_LOCK_PATH_FORMAT "/tmp/plx-%lu-daemon-v2.lock"

/* 全局 arena 保留第一页作为头，topic 区域从后续页边界开始。 */
typedef struct plxd_arena_header_s {
    uint32_t magic;
    uint32_t version;
    uint32_t header_size;
    uint32_t page_size;
    uint64_t mapped_size;
    uint64_t max_size;
    uint64_t topic_count;
    uint64_t reserved;
} plxd_arena_header_t;

typedef struct plxd_init_request_s {
    uint32_t magic;
    uint32_t version;
    uint32_t request_size;
    uint32_t operation;
    uint64_t max_size;
    char topic[PLX_MAX_TOPIC + 1u];
} plxd_init_request_t;

typedef struct plxd_init_response_s {
    uint32_t magic;
    uint32_t version;
    uint32_t response_size;
    int32_t status;
    uint64_t offset;
    uint64_t region_size;
    uint64_t capacity;
    uint64_t reserved;
} plxd_init_response_t;

typedef struct plx_shm_subscriber_s {
    _Alignas(64) _Atomic uint32_t state;
    _Atomic uint32_t wake_sequence;
    uint64_t owner_token;
    _Atomic uint64_t read_pos;
    uint64_t reserved[5];
} plx_shm_subscriber_t;

typedef struct plx_shm_slot_s {
    _Atomic uint64_t sequence;
    uint32_t frame_len;
    uint8_t frame[PLX_SHM_FRAME_CAPACITY];
    uint8_t reserved[3];
} plx_shm_slot_t;

typedef struct plx_shm_ring_s {
    uint32_t magic;
    uint32_t version;
    uint32_t header_size;
    _Atomic uint32_t state;
    uint32_t capacity;
    uint32_t max_subscribers;
    uint32_t frame_capacity;
    uint32_t reserved;
    _Atomic uint32_t active_subscribers;
    uint32_t reserved_tail;
    _Atomic uint64_t write_pos;
    uint64_t mapping_size;
    uint64_t topic_hash;
    char topic[PLX_MAX_TOPIC + 1u];
    uint8_t reserved_topic[7];
    _Alignas(64) plx_shm_subscriber_t subscribers[PLX_SHM_MAX_SUBSCRIBERS];
} plx_shm_ring_t;

enum {
    PLX_SHM_RING_READY = 1
};

enum {
    PLX_SHM_SUB_FREE = 0,
    PLX_SHM_SUB_REGISTERING = 1,
    PLX_SHM_SUB_ACTIVE = 2
};

#endif
