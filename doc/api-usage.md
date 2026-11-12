# Plexus 公共 API 使用说明（当前实现）

本文描述当前仓库**已经实现**的最小公共 API。接口名称和基本形式参考原方案，但本版本只验证本机直接发布/订阅，不冻结正式 ABI，也不包含共享内存、跨节点、业务域、QoS 或持久化能力。

> 文中的代码片段用于说明调用顺序，为便于阅读省略了集中声明、单一出口和部分防御性检查；仓库实际源码（`inc/`、`src/`、`demo/`）遵循 [编码规范](coding-standards.md)。

## 1. 适用范围与前置条件

- 平台：Linux，C11，依赖 POSIX API 和 `AF_UNIX SOCK_DGRAM`；事件后端可选 `epoll` 或原生 `io_uring`。
- 头文件：`#include <plexus/plexus.h>`，编译时加 `-Iinc`。
- 构建：在仓库根目录执行 `make debug`，共享库位于 `build/lib/`；默认后端为 epoll。
- A/B 后端：执行 `make clean && make debug CPPFLAGS="-DPLX_BACKEND=PLX_BACKEND_IO_URING"` 可切换为 io_uring；无需修改 Makefile，也不链接 liburing。io_uring 需要内核 UAPI、`CONFIG_IO_URING` 和本实现使用的基础操作；其中 LINK_TIMEOUT 自 5.5 起提供，因此最低需要 5.5，建议受维护的 6.x LTS。
- 链接：`-Lbuild/lib -lplexus`；运行前设置 `LD_LIBRARY_PATH=build/lib`，或把 `build/lib` 加入系统库搜索路径。
- 当前每个 `plx_ctx_t` 最多一个订阅；没有历史消息，发布早于订阅的数据不会补投。
- 当前实现未做跨线程同步，建议一个上下文只在一个线程中使用；回调在调用 `plx_poll` 的线程里执行。

## 2. 对象模型与生命周期

```text
plx_open(NULL)                    创建上下文
    │
    ├── plx_subscribe(topic, cb)  绑定本机端点并注册回调
    │       │
    │       └── plx_poll()        等待事件，在调用线程执行回调
    │
    ├── plx_pub(topic, data, len) 直接发送给该 topic 的本机订阅端点
    │
    └── plx_unsubscribe(id) / plx_close(ctx)
```

- `plx_ctx_t` 是不透明类型，内部布局不公开。
- 一个上下文可以只发布、只订阅，也可以先订阅再发布；但订阅后同一上下文最多保留一个订阅。
- 订阅端点按 `UID + topic` 哈希目录发现，发布端不需要先向任何 daemon 注册。
- 回调使用的 `plx_msg_t` 只在本次回调期间有效，回调返回后不得继续持有 `topic`、`data` 指针。
- `plx_pub` 是阻塞调用：epoll 等待 `sendto` 完成，io_uring 等待发送 CQE。返回 `PLX_OK` 只表示本机发送路径没有报错，不表示对端已经执行回调；当前没有 ACK。
- 发送背压：发送 socket 为非阻塞，若至少一个订阅端点接收队列已满，本次未发送到该端点并返回 `PLX_ERR_AGAIN`，调用方可稍后重试。一次调用可能已成功发送到部分端点，重试是否可接受由调用方决定。

## 3. 常量、类型与错误码

### 3.1 上限

| 常量 | 值 | 含义 |
| --- | --- | --- |
| `PLX_MAX_TOPIC` | 64 | topic 最大字节数（不含结尾 NUL） |
| `PLX_MAX_PAYLOAD` | 4096 | 单次发布的 payload 最大字节数 |

### 3.2 主要类型

```c
typedef struct plx_ctx_s plx_ctx_t;    /* 不透明上下文 */
typedef int plx_sub_id_t;              /* 订阅 ID，当前成功时恒为 1 */

typedef struct plx_config_s {
    uint32_t size;                     /* 必须等于 sizeof(plx_config_t) */
} plx_config_t;

typedef struct plx_msg_s {
    const char *topic;                 /* 完整 topic，以 NUL 结尾 */
    const void *data;                  /* payload 起始地址；len 为 0 时指向帧尾 */
    size_t len;                        /* payload 字节数 */
} plx_msg_t;

typedef void (*plx_cb_t)(plx_msg_t *msg, void *user_data);
```

### 3.3 错误码

| 错误码 | 值 | 含义 |
| --- | --- | --- |
| `PLX_OK` | 0 | 成功 |
| `PLX_ERR_INVAL` | -1 | 参数非法，例如空指针、空 topic、topic 超长、payload 超长、状态不允许 |
| `PLX_ERR_NOMEM` | -2 | 内存不足（当前 `plx_open` 失败时直接返回 `NULL`） |
| `PLX_ERR_NOTFOUND` | -5 | 订阅 ID 不存在或当前没有订阅 |
| `PLX_ERR_LIMIT` | -7 | 内部路径/名称长度不足 |
| `PLX_ERR_PROTO` | -9 | 收到的数据报不符合帧格式 |
| `PLX_ERR_AGAIN` | -11 | 至少一个订阅端点接收队列已满，本次未发送到该端点；可稍后重试 |
| `PLX_ERR_IO` | -12 | 本机 socket、目录、事件后端或文件系统操作失败 |

除 `plx_poll` 的 `0` 表示超时外，其余接口返回负数均表示失败。`plx_open` 失败返回 `NULL`，`plx_close` 没有返回值。

## 4. API 逐个说明

### 4.1 `plx_open`

```c
plx_ctx_t *plx_open(const plx_config_t *cfg);
```

创建独立上下文。当前配置结构只保留 `size` 字段：

- `cfg == NULL`：使用默认配置，等价于 `plx_open(NULL)`。
- `cfg != NULL`：要求 `cfg->size == sizeof(plx_config_t)`，否则返回 `NULL`。
- 成功返回上下文指针；失败返回 `NULL`。
- 内部会创建所选后端的事件资源和 `AF_UNIX` 数据报 socket；退订会关闭 socket，之后再发布或订阅时按需重建。io_uring 后端直接创建和映射 ring，不依赖 liburing。

```c
/*
 * 文件：open_example.c
 * 日期：2026-11-12
 * 功能：演示使用默认配置创建并关闭一个 Plexus 上下文。
 * 历史：2026-11-12 创建，按项目编码规范编写。
 */
#include <plexus/plexus.h>
#include <stdio.h>

/*
 * 功能：创建默认配置的上下文，成功后立即关闭。
 * 入参：无。
 * 返回值：0 表示成功；1 表示上下文创建失败。
 * 备注：只演示生命周期，不发布或订阅消息。
 */
int main(void)
{
    plx_ctx_t *ctx = NULL;
    int exit_status = 0;

    ctx = plx_open(NULL);
    if (ctx == NULL) {
        (void)fprintf(stderr, "plx_open failed\n"); /* 输出失败不影响流程。 */
        exit_status = 1;
        goto cleanup;
    }

cleanup:
    plx_close(ctx);
    ctx = NULL;
    return exit_status;
}
```

### 4.2 `plx_close`

```c
void plx_close(plx_ctx_t *plx);
```

释放上下文。`plx_close(NULL)` 是空操作。

- 如果上下文仍有订阅，会先自动退订：移除后端订阅兴趣和本机端点文件，并关闭 socket。
- 关闭后不得再使用该上下文指针。
- 正常退出和错误退出都应调用 `plx_close`，避免遗留端点文件。

### 4.3 `plx_pub`

```c
int plx_pub(plx_ctx_t *plx, const char *topic,
            const void *data, size_t len);
```

一步发布原始字节，不创建 loan，也不返回消息句柄。

参数约束：

- `plx` 必须由 `plx_open` 创建。
- `topic` 非空，长度 1..64 字节；当前只做普通字符串全等匹配，不识别通配符、前缀或正则。
- `len <= PLX_MAX_PAYLOAD`。
- `data == NULL` 仅在 `len == 0` 时合法。
- payload 为 0 字节时仍会发送一个只含 topic 的数据报。

返回值：

- `PLX_OK`：发送路径完成。**没有订阅者时也返回 `PLX_OK`**；目录不存在视为“当前无订阅者”。
- `PLX_ERR_INVAL`：参数或 topic 不合法。
- `PLX_ERR_IO`：目录遍历、socket 创建或发送出现非预期错误。
- `PLX_ERR_AGAIN`：至少一个订阅端点的接收队列已满，本次未发送到该端点；通常表示接收侧处理不过来，应稍后重试或降低发送速率。
- `PLX_ERR_LIMIT`：内部路径缓冲区不足（正常 topic 下不会出现）。
- `PLX_ERR_NOMEM`：端点缓存扩容失败。

当前语义要点：

- 发布端直接向匹配 topic 目录中的每个本机端点发送数据报，不经过 daemon。
- 发布端按 topic 目录缓存端点地址；缓存槽数量按需从 8 个动态翻倍，不再有固定 16 槽上限。每个槽注册 inotify 监听目录的创建、删除、移动和属性变化，事件到达时使对应槽失效，下一次发布重建。监听不可用时回退到目录元数据（`st_dev`、`st_ino`、`st_size`、`st_mtim`、`st_ctim`）比较。缓存命中时发布热路径不再 `lstat`/`opendir`，新增或退订的端点由 inotify 或元数据变化触发重建，不会漏发。
- 一次调用会依次向缓存中的所有端点发送。发送 socket 为非阻塞：某个端点返回 `EAGAIN`/`EWOULDBLOCK` 时，该端点本次未收到数据且调用返回 `PLX_ERR_AGAIN`，其他仍可发送的端点继续尝试；调用方可在稍后重试，是否重试已成功的端点由调用方决定。
- io_uring 后端在发送 CQE 回收后才返回，返回后不再引用 `data` 或内部目标地址。若提交或等待过程发生无法安全回收的异常，后端会先关闭 ring 以取消请求，再将该上下文标记为失效，后续发布、订阅和轮询返回 `PLX_ERR_IO`，应关闭并重新打开上下文。
- 端点不存在或连接被拒绝（`ENOENT`/`ECONNREFUSED`）会被忽略；其他发送错误会记为 `PLX_ERR_IO`。后端仍健康时继续尝试其余端点；后端已永久失效时停止枚举并返回错误。
- 返回值不代表接收回调已经执行，也没有端到端确认。
- 同一 topic 有多个订阅者时，每个订阅端点都会收到一份数据报。

示例：

```c
/*
 * 文件：publisher_example.c
 * 日期：2026-11-12
 * 功能：演示发布一条本机消息并关闭上下文。
 * 历史：2026-11-12 创建，按项目编码规范编写。
 */
#include <plexus/plexus.h>
#include <stdint.h>
#include <stdio.h>

/*
 * 功能：向 demo.basic 发布一条 5 字节消息。
 * 入参：无。
 * 返回值：0 表示成功；1 表示创建上下文或发布失败。
 * 备注：没有订阅者时 plx_pub 也返回 PLX_OK。
 */
int main(void)
{
    static const uint8_t payload[] = {'h', 'e', 'l', 'l', 'o'};
    plx_ctx_t *ctx = NULL;
    int pub_status = PLX_OK;
    int exit_status = 0;

    ctx = plx_open(NULL);
    if (ctx == NULL) {
        (void)fprintf(stderr, "plx_open failed\n"); /* 输出失败不影响流程。 */
        exit_status = 1;
        goto cleanup;
    }

    pub_status = plx_pub(ctx, "demo.basic", payload, sizeof(payload));
    if (pub_status != PLX_OK) {
        (void)fprintf(stderr, "plx_pub failed: %d\n", pub_status); /* 输出失败不影响流程。 */
        exit_status = 1;
        goto cleanup;
    }

    (void)printf("published %zu bytes\n", sizeof(payload)); /* 输出失败不影响流程。 */

cleanup:
    plx_close(ctx);
    ctx = NULL;
    return exit_status;
}
```

### 4.4 `plx_subscribe`

```c
plx_sub_id_t plx_subscribe(plx_ctx_t *plx, const char *pattern,
                           plx_cb_t cb, void *ud);
```

为上下文注册一个订阅。当前 `pattern` 是完整 topic 字符串，不是通配表达式。

参数约束：

- `plx` 非空。
- `cb` 非空。
- 当前上下文尚未订阅；同一上下文重复订阅返回 `PLX_ERR_INVAL`。
- `pattern` 非空且长度 1..64 字节。
- `ud` 会原样传给回调，可为 `NULL`。

返回值：

- 成功返回正数订阅 ID（当前实现恒为 `1`）。
- `PLX_ERR_INVAL`：上下文、回调、topic 或订阅状态不合法。
- `PLX_ERR_IO`：目录创建、`bind` 或后端订阅登记失败。
- `PLX_ERR_LIMIT`：内部路径或端点名称缓冲区不足。

当前语义要点：

- `plx_subscribe` 返回前已经完成目录创建、`bind` 和后端订阅登记，因此成功返回后发布端即可发现该端点。
- 端点位于 `/tmp/plx-<uid>/<topic-hash>/<pid>-<sequence>`，目录权限为 `0700`。
- 一个上下文只保留一个订阅；要订阅多个 topic，请创建多个上下文，或按业务需要拆分进程/线程。
- 回调不会在 `plx_subscribe` 中执行，只会在后续 `plx_poll` 中执行。

示例：

```c
/*
 * 文件：subscribe_example.c
 * 日期：2026-11-12
 * 功能：演示订阅一个 topic，随后关闭上下文。
 * 历史：2026-11-12 创建，按项目编码规范编写。
 */
#include <plexus/plexus.h>
#include <stdio.h>

/*
 * 功能：订阅回调占位，本示例不处理收到的消息。
 * 入参 message：本次收到的消息，可能为空。
 * 入参 user_data：订阅时传入的用户数据，可能为空。
 * 返回值：无。
 * 备注：真实业务应在此校验并处理消息，或转交接收队列。
 */
static void demo_handle_message(plx_msg_t *message, void *user_data)
{
    (void)message;   /* 示例不读取消息内容。 */
    (void)user_data; /* 示例不使用回调用户数据。 */
}

/*
 * 功能：订阅 demo.basic，成功后直接关闭上下文。
 * 入参：无。
 * 返回值：0 表示成功；1 表示创建上下文或订阅失败。
 * 备注：plx_close 会自动退订；订阅成功后发布端才能发现本端点。
 */
int main(void)
{
    plx_ctx_t *ctx = NULL;
    plx_sub_id_t sub_id = 0;
    int exit_status = 0;

    ctx = plx_open(NULL);
    if (ctx == NULL) {
        (void)fprintf(stderr, "plx_open failed\n"); /* 输出失败不影响流程。 */
        exit_status = 1;
        goto cleanup;
    }

    sub_id = plx_subscribe(ctx, "demo.basic", demo_handle_message, NULL);
    if (sub_id < 0) {
        (void)fprintf(stderr, "plx_subscribe failed: %d\n", sub_id); /* 输出失败不影响流程。 */
        exit_status = 1;
        goto cleanup;
    }

    (void)printf("subscribed\n"); /* 输出失败不影响流程。 */

cleanup:
    plx_close(ctx);
    ctx = NULL;
    return exit_status;
}
```

上面的回调示例只演示用法；真实接收通常要循环调用 `plx_poll` 直到收到目标消息或超时，见第 5 节的完整示例。

### 4.5 `plx_unsubscribe`

```c
int plx_unsubscribe(plx_ctx_t *plx, plx_sub_id_t id);
```

取消订阅并清理本机端点。

参数约束：

- `plx` 可以为 `NULL`；为空时直接返回 `PLX_ERR_NOTFOUND`。
- `id` 必须是 `plx_subscribe` 返回的订阅 ID；当前实现要求 `id == 1`。
- 当前上下文必须处于已订阅状态，否则返回 `PLX_ERR_NOTFOUND`。

返回值：

- `PLX_OK`：成功移除后端订阅兴趣、删除端点文件并关闭订阅 socket。
- `PLX_ERR_NOTFOUND`：`plx` 为空、ID 无效或当前没有订阅。
- `PLX_ERR_IO`：后端清理或 `unlink` 出现非预期错误；仍会继续关闭 socket 并清除订阅状态。

当前语义要点：

- 退订后该上下文仍可用于后续 `plx_pub` 或重新 `plx_subscribe`；socket 会按需重新创建。
- 退订后旧回调不会再被触发。
- 正常退出时可以先显式退订再 `plx_close`；也可以直接 `plx_close`，后者会自动退订。

### 4.6 `plx_poll`

```c
int plx_poll(plx_ctx_t *plx, int timeout_ms);
```

等待并批量处理本机事件，在调用线程内同步执行订阅回调。

`timeout_ms` 语义：

- `> 0`：最多等待指定毫秒。
- `0`：立即检查，不阻塞。
- `-1`：持续等待，直到有一个事件。
- 其他负数：返回 `PLX_ERR_INVAL`。

返回值：

- `1`：处理了一个及以上事件。每个完整 topic 与订阅 topic 全等的数据报都会触发一次回调；topic 不相等时（例如哈希目录中混入其他 topic 的数据报）该数据报被消耗但不触发回调。
- `0`：等待超时，没有事件。
- `PLX_ERR_INVAL`：上下文为空、超时参数非法，或当前没有有效订阅/回调。
- `PLX_ERR_IO`：后端等待、接收或完成事件处理出现非预期错误。
- `PLX_ERR_PROTO`：数据报截断或超长、topic 长度字段非法、帧长度不足，或 topic 中嵌入 NUL。

当前语义要点：

- 事件就绪后会把 socket 接收队列取干，单次调用最多处理 `PLX_POLL_BATCH`（当前 32）个数据报，回调按到达顺序逐条执行；队列中还有数据时，下一次调用立即返回。持续接收仍需循环调用。
- 回调在 `plx_poll` 的调用线程中执行，库不创建工作线程。
- `plx_msg_t` 的 `topic` 是本次调用栈上的 topic 副本，`data` 指向本次调用的接收缓冲区；回调返回后立即失效。
- 回调应尽快返回，不要阻塞；当前实现没有回调侧积压队列、重入保护或异步投递，发送侧的背压通过 `plx_pub` 的 `PLX_ERR_AGAIN` 表达。
- io_uring 后端的有限等待使用 RECVMSG + LINK_TIMEOUT，并在正常返回前回收接收和超时 CQE。发送和接收参数存放在独立的私有堆请求存储中；灾难性异常路径关闭 ring 并标记后端失效，相关请求存储和映射保留到进程退出，避免内核异步释放期间的悬空引用。
- 当前没有“接收端就绪”事件或控制面消息，`plx_poll` 只处理 topic 数据报。

完整接收循环示例：

```c
/*
 * 文件：poll_example.c
 * 日期：2026-11-12
 * 功能：演示订阅、轮询接收一条消息并在退出前清理资源。
 * 历史：2026-11-12 创建，按项目编码规范编写。
 */
#include <plexus/plexus.h>
#include <stdbool.h>
#include <stdint.h>
#include <stdio.h>
#include <string.h>

/* 示例回调与主流程共享的接收状态。 */
typedef struct demo_state_s {
    bool done;  /* 已收到一条消息。 */
    bool valid; /* 消息 topic 与 payload 均符合预期。 */
} demo_state_t;

/*
 * 功能：校验收到的消息，并记录接收结果。
 * 入参 message：本次收到的消息，可能为空。
 * 入参 user_data：指向 demo_state_t 的接收状态，不得为空。
 * 返回值：无。
 * 备注：回调在 plx_poll 调用线程中执行，message 仅在本次回调内有效。
 */
static void demo_handle_message(plx_msg_t *message, void *user_data)
{
    demo_state_t *state = NULL;
    const char *expected = "hello";
    const uint8_t *data = NULL;
    size_t expected_len = 5u;
    int compare_status = 0;

    if (user_data == NULL) {
        goto out;
    }
    state = (demo_state_t *)user_data;
    state->done = true;

    if ((message == NULL) || (message->topic == NULL)) {
        state->valid = false;
        goto out;
    }

    (void)printf("recv topic=%s len=%zu\n", message->topic, message->len); /* 输出失败不影响流程。 */
    if (message->len != expected_len) {
        state->valid = false;
        goto out;
    }
    if (message->data == NULL) {
        state->valid = false;
        goto out;
    }

    data = (const uint8_t *)message->data;
    compare_status = memcmp(data, expected, expected_len);
    if (compare_status != 0) {
        state->valid = false;
        goto out;
    }

    state->valid = true;
    (void)printf("data=%.*s\n", (int)expected_len, expected); /* 输出失败不影响流程。 */

out:
    return;
}

/*
 * 功能：订阅 demo.basic，轮询接收一条 hello 消息并校验内容。
 * 入参：无。
 * 返回值：0 表示收到且校验通过；1 表示创建、订阅、轮询或校验失败。
 * 备注：plx_poll 超时为 3 s；plx_close 会自动退订。
 */
int main(void)
{
    demo_state_t state;
    plx_ctx_t *ctx = NULL;
    plx_sub_id_t sub_id = 0;
    int poll_status = PLX_OK;
    int unsubscribe_status = PLX_OK;
    int exit_status = 0;
    bool subscribed = false;

    (void)memset(&state, 0, sizeof(state)); /* 返回值仅为目标地址，无需检查。 */

    ctx = plx_open(NULL);
    if (ctx == NULL) {
        (void)fprintf(stderr, "plx_open failed\n"); /* 输出失败不影响流程。 */
        exit_status = 1;
        goto cleanup;
    }

    sub_id = plx_subscribe(ctx, "demo.basic", demo_handle_message, &state);
    if (sub_id < 0) {
        (void)fprintf(stderr, "plx_subscribe failed: %d\n", sub_id); /* 输出失败不影响流程。 */
        exit_status = 1;
        goto cleanup;
    }
    subscribed = true;
    (void)printf("subscribed\n"); /* 输出失败不影响流程。 */

    while (!state.done) {
        poll_status = plx_poll(ctx, 3000);
        if (poll_status < 0) {
            (void)fprintf(stderr, "plx_poll failed: %d\n", poll_status); /* 输出失败不影响流程。 */
            exit_status = 1;
            break;
        }
        if (poll_status == 0) {
            (void)fprintf(stderr, "plx_poll timeout\n"); /* 输出失败不影响流程。 */
            exit_status = 1;
            break;
        }
    }

    if (!state.done || !state.valid) {
        exit_status = 1;
    }

cleanup:
    if (subscribed) {
        unsubscribe_status = plx_unsubscribe(ctx, sub_id);
        if (unsubscribe_status != PLX_OK) {
            (void)fprintf(stderr, "plx_unsubscribe failed: %d\n",
                           unsubscribe_status); /* 输出失败不影响流程。 */
            exit_status = 1;
        }
    }
    plx_close(ctx);
    ctx = NULL;
    return exit_status;
}
```

## 5. 最小可运行示例

下面两个文件分别是最小发布端和订阅端。发布端发送 5 字节 `hello`，订阅端等待并打印收到的 topic、长度和 payload。示例按 `doc/coding-standards.md` 编写：包含文件头、集中声明、单一出口和返回值检查。

### 5.1 `publisher.c`

```c
/*
 * 文件：publisher.c
 * 日期：2026-11-12
 * 功能：最小发布端，向 demo.basic 发布 5 字节 hello。
 * 历史：2026-11-12 创建，按项目编码规范编写。
 */
#include <plexus/plexus.h>
#include <stdint.h>
#include <stdio.h>

/*
 * 功能：创建上下文，发布一条 hello 消息并关闭上下文。
 * 入参：无。
 * 返回值：0 表示成功；1 表示创建上下文或发布失败。
 * 备注：没有订阅者时 plx_pub 也返回 PLX_OK。
 */
int main(void)
{
    static const uint8_t payload[] = {'h', 'e', 'l', 'l', 'o'};
    plx_ctx_t *ctx = NULL;
    int pub_status = PLX_OK;
    int exit_status = 0;

    ctx = plx_open(NULL);
    if (ctx == NULL) {
        (void)fprintf(stderr, "plx_open failed\n"); /* 输出失败不影响流程。 */
        exit_status = 1;
        goto cleanup;
    }

    pub_status = plx_pub(ctx, "demo.basic", payload, sizeof(payload));
    if (pub_status != PLX_OK) {
        (void)fprintf(stderr, "plx_pub failed: %d\n", pub_status); /* 输出失败不影响流程。 */
        exit_status = 1;
        goto cleanup;
    }

    (void)printf("published %zu bytes\n", sizeof(payload)); /* 输出失败不影响流程。 */

cleanup:
    plx_close(ctx);
    ctx = NULL;
    return exit_status;
}
```

### 5.2 `subscriber.c`

```c
/*
 * 文件：subscriber.c
 * 日期：2026-11-12
 * 功能：最小订阅端，订阅 demo.basic 并校验收到的 hello。
 * 历史：2026-11-12 创建，按项目编码规范编写。
 */
#include <plexus/plexus.h>
#include <stdbool.h>
#include <stdint.h>
#include <stdio.h>
#include <string.h>

/* 示例回调与主流程共享的接收状态。 */
typedef struct demo_state_s {
    bool done;  /* 已收到一条消息。 */
    bool valid; /* 消息 topic 与 payload 均符合预期。 */
} demo_state_t;

/*
 * 功能：校验收到的消息，并记录接收结果。
 * 入参 message：本次收到的消息，可能为空。
 * 入参 user_data：指向 demo_state_t 的接收状态，不得为空。
 * 返回值：无。
 * 备注：回调在 plx_poll 调用线程中执行，message 仅在本次回调内有效。
 */
static void demo_handle_message(plx_msg_t *message, void *user_data)
{
    demo_state_t *state = NULL;
    const char *expected = "hello";
    const uint8_t *data = NULL;
    size_t expected_len = 5u;
    int compare_status = 0;

    if (user_data == NULL) {
        goto out;
    }
    state = (demo_state_t *)user_data;
    state->done = true;

    if ((message == NULL) || (message->topic == NULL)) {
        state->valid = false;
        goto out;
    }

    (void)printf("recv topic=%s len=%zu\n", message->topic, message->len); /* 输出失败不影响流程。 */
    if (message->len != expected_len) {
        state->valid = false;
        goto out;
    }
    if (message->data == NULL) {
        state->valid = false;
        goto out;
    }

    data = (const uint8_t *)message->data;
    compare_status = memcmp(data, expected, expected_len);
    if (compare_status != 0) {
        state->valid = false;
        goto out;
    }

    state->valid = true;
    (void)printf("data=%.*s\n", (int)expected_len, expected); /* 输出失败不影响流程。 */

out:
    return;
}

/*
 * 功能：订阅 demo.basic，轮询接收一条 hello 消息并校验内容。
 * 入参：无。
 * 返回值：0 表示收到且校验通过；1 表示创建、订阅、轮询或校验失败。
 * 备注：plx_poll 超时为 3 s；plx_close 会自动退订。
 */
int main(void)
{
    demo_state_t state;
    plx_ctx_t *ctx = NULL;
    plx_sub_id_t sub_id = 0;
    int poll_status = PLX_OK;
    int unsubscribe_status = PLX_OK;
    int exit_status = 0;
    bool subscribed = false;

    (void)memset(&state, 0, sizeof(state)); /* 返回值仅为目标地址，无需检查。 */

    ctx = plx_open(NULL);
    if (ctx == NULL) {
        (void)fprintf(stderr, "plx_open failed\n"); /* 输出失败不影响流程。 */
        exit_status = 1;
        goto cleanup;
    }

    sub_id = plx_subscribe(ctx, "demo.basic", demo_handle_message, &state);
    if (sub_id < 0) {
        (void)fprintf(stderr, "plx_subscribe failed: %d\n", sub_id); /* 输出失败不影响流程。 */
        exit_status = 1;
        goto cleanup;
    }
    subscribed = true;
    (void)printf("subscribed\n"); /* 输出失败不影响流程。 */

    while (!state.done) {
        poll_status = plx_poll(ctx, 3000);
        if (poll_status < 0) {
            (void)fprintf(stderr, "plx_poll failed: %d\n", poll_status); /* 输出失败不影响流程。 */
            exit_status = 1;
            break;
        }
        if (poll_status == 0) {
            (void)fprintf(stderr, "plx_poll timeout\n"); /* 输出失败不影响流程。 */
            exit_status = 1;
            break;
        }
    }

    if (!state.done || !state.valid) {
        exit_status = 1;
    }

cleanup:
    if (subscribed) {
        unsubscribe_status = plx_unsubscribe(ctx, sub_id);
        if (unsubscribe_status != PLX_OK) {
            (void)fprintf(stderr, "plx_unsubscribe failed: %d\n",
                           unsubscribe_status); /* 输出失败不影响流程。 */
            exit_status = 1;
        }
    }
    plx_close(ctx);
    ctx = NULL;
    return exit_status;
}
```

### 5.3 编译与运行

```sh
make debug

cc -Iinc -std=c11 -D_POSIX_C_SOURCE=200809L \
   subscriber.c -Lbuild/lib -lplexus -o subscriber
cc -Iinc -std=c11 -D_POSIX_C_SOURCE=200809L \
   publisher.c -Lbuild/lib -lplexus -o publisher
```

先在一个终端启动订阅端：

```sh
LD_LIBRARY_PATH=build/lib ./subscriber
```

确认输出 `subscribed` 后，在另一个终端运行发布端：

```sh
LD_LIBRARY_PATH=build/lib ./publisher
```

预期订阅端打印 `recv topic=demo.basic len=5` 和 `data=hello`，两个进程都正常退出。

仓库自带的完整两进程演示使用：

```sh
sh script/run_demo.sh
```

该脚本会等待订阅就绪后再启动发布端，并校验 topic、长度和原始字节；成功输出 `Plexus direct-delivery demo passed.`。

## 6. 使用建议与常见错误

- **先订阅，后发布**：当前没有历史消息缓存。发布早于订阅完成时，数据不会补投。
- **检查每个返回值**：尤其不要把 `plx_pub` 的 `PLX_OK` 理解成对端已收到；它只表示本机发送路径没有报错。
- **不要持有消息指针**：`plx_msg_t` 的 `topic`、`data` 只在本次回调内有效；需要保留时请自行复制。
- **处理 PLX_ERR_AGAIN**：接收方取包速度不足时，发布返回 `PLX_ERR_AGAIN`；通常应稍后重试或降速。重试前请确认业务上可以接受部分订阅者已收到、部分未收到的情况。
- **持续接收要循环 poll**：一次 `plx_poll` 最多处理 `PLX_POLL_BATCH`（当前 32）个数据报，队列中还有数据时下一次调用立即返回。
- **一个上下文一个订阅**：当前重复调用 `plx_subscribe` 会返回 `PLX_ERR_INVAL`。需要多个 topic 时创建多个上下文。
- **topic 是精确匹配**：没有通配符、前缀、正则或大小写折叠；`demo.basic` 与 `demo.Basic` 是两个 topic。
- **回调里不要执行重入或生命周期操作**：回调在 `plx_poll` 调用线程中同步执行；当前批量实现下，不要调用 `plx_close()`、`plx_unsubscribe()` 或递归 `plx_poll()`，应在回调中设置标志，待 `plx_poll()` 返回后再处理。详见 [known-limitations.md](known-limitations.md)。
- **正常清理**：显式 `plx_unsubscribe` 或直接 `plx_close` 都可以；异常崩溃可能遗留 `/tmp/plx-<uid>/...` 端点文件，当前版本不做完整的生命周期回收。
- **单线程使用**：当前实现没有内部锁，建议一个上下文只在一个线程中使用。

## 7. 当前限制

- 仅支持本机 `AF_UNIX SOCK_DGRAM` 直接投递，不支持跨节点。
- 每个上下文最多一个订阅，topic 只做完整字符串匹配。
- 没有共享内存、eventfd、数据中转、业务域、QoS、持久化、历史消息、发布确认、断线重连、多级队列或重试调度、心跳；发送侧的背压只通过 `PLX_ERR_AGAIN` 单次提示。
- `plexusd` 只是构建产物占位程序，不参与当前 demo 的运行路径。
- 公共 API 仍是初版最小子集，后续可能调整，不构成冻结 ABI。

更完整的实现边界和后续迭代顺序见 [development-guide.md](development-guide.md)；本次评审发现的问题见 [known-limitations.md](known-limitations.md)；构建与仓库说明见 [README.md](../README.md)。
