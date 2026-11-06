#include <stdio.h>

/*
 * 没有业务域的本机 demo 不启动 daemon。
 * 保留此最小目标只为维持 release 的构建产物，不承担注册或数据转发。
 */
int main(void)
{
    puts("plexusd: no role in the local direct-delivery demo");
    return 0;
}
