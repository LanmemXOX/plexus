/*
 * 创建日期: 2026-11-09
 * 功能: plexusd 占位程序，不参与本机直接发布/订阅 demo。
 * 历史:
 *   2026-11-10 按 doc/coding-standards.md 统一单一出口和返回值检查。
 */

#include <stdio.h>

/*
 * 没有业务域的本机 demo 不启动 daemon。
 * 保留此最小目标只为维持 release 的构建产物，不承担注册或数据转发。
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
