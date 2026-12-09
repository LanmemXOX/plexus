/*
 * 创建日期: 2026-12-09
 * 功能: 读取 Linux /proc 中的进程启动时间，用于订阅槽存活检测。
 * 历史:
 *   2026-12-09 v0.2.2 新增，供客户端登记 owner token 和 daemon 回收死订阅者。
 */
#define _GNU_SOURCE
#include "internal.h"

#include <errno.h>
#include <fcntl.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>

/*
 * 功能：读取指定 PID 的 /proc/<pid>/stat 第 22 字段 starttime。
 * 入参 pid：目标进程号。
 * 出参 start_time：进程启动时间（clock ticks since boot）。
 * 返回值：成功 PLX_OK；进程不存在 PLX_ERR_NOTFOUND；其他读取/解析失败 PLX_ERR_IO。
 * 备注：comm 字段可能包含空格和右括号，因此从最后一个 ')' 之后开始解析。
 */
int plx_internal_proc_start_time(pid_t pid, uint64_t *start_time)
{
    char path[64];
    char buf[1024];
    char *cursor = NULL;
    char *end = NULL;
    unsigned long long value = 0u;
    ssize_t io_size = 0;
    int field = 0;
    int fd = -1;
    int result = PLX_ERR_IO;

    if (start_time == NULL || pid <= 0) {
        result = PLX_ERR_INVAL;
        goto out;
    }
    (void)snprintf(path, sizeof(path), "/proc/%ld/stat", (long)pid);
    fd = open(path, O_RDONLY | O_CLOEXEC);
    if (fd < 0) {
        if (errno == ENOENT || errno == ESRCH) {
            result = PLX_ERR_NOTFOUND;
        }
        goto out;
    }
    do {
        io_size = read(fd, buf, sizeof(buf) - 1u);
    } while (io_size < 0 && errno == EINTR);
    if (io_size <= 0) {
        goto out;
    }
    buf[io_size] = '\0';
    cursor = strrchr(buf, ')');
    if (cursor == NULL) {
        goto out;
    }
    cursor++;
    /* 已跳过 pid 和 comm，cursor 指向第 3 字段 state。 */
    for (field = 3; field <= 22; field++) {
        while (*cursor == ' ') {
            cursor++;
        }
        if (*cursor == '\0') {
            goto out;
        }
        if (field == 22) {
            errno = 0;
            value = strtoull(cursor, &end, 10);
            if (errno != 0 || end == cursor) {
                goto out;
            }
            *start_time = (uint64_t)value;
            result = PLX_OK;
            goto out;
        }
        while (*cursor != '\0' && *cursor != ' ') {
            cursor++;
        }
    }

out:
    if (fd >= 0) {
        (void)close(fd);
    }
    return result;
}
