/*
 * 创建日期: 2026-11-09
 * 功能: plexusd 占位程序，不参与本机直接发布/订阅 demo。
 * 历史:
 *   2026-11-10 按 doc/coding-standards.md 统一单一出口和返回值检查。
 */

#include <stdio.h>

/*
 * 功能：plexusd 占位程序入口。
 * 入参：无。
 * 返回值：0 表示输出成功；1 表示标准输出失败。
 * 备注：本机直接发布/订阅 demo 不启动 daemon，此目标只维持构建产物。
 */
int main(void)
{
    int puts_status = 0;
    int result = 0;

    puts_status = puts("plexusd: no role in the local direct-delivery demo");
    if (puts_status < 0) {
        result = 1;
    }
    return result;
}
