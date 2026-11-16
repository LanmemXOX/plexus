/*
 * 创建日期: 2026-11-11
 * 功能: Plexus lib 后端编译期选择。
 * 历史:
 *   2026-11-11 增加 epoll 与 io_uring A/B 后端宏。
 *   2026-11-13 保留既有宏名，PLX_BACKEND_IO_URING 改选共享内存后端。
 */

#ifndef PLEXUS_BACKEND_CONFIG_H_
#define PLEXUS_BACKEND_CONFIG_H_

#define PLX_BACKEND_EPOLL 1
#define PLX_BACKEND_IO_URING 2

/* 修改此宏，或通过 CPPFLAGS 覆盖，即可切换后端；Makefile 无需修改。 */
#ifndef PLX_BACKEND
#define PLX_BACKEND PLX_BACKEND_EPOLL
#endif

#if (PLX_BACKEND != PLX_BACKEND_EPOLL) && (PLX_BACKEND != PLX_BACKEND_IO_URING)
#error "PLX_BACKEND must be PLX_BACKEND_EPOLL or PLX_BACKEND_IO_URING"
#endif

#endif /* PLEXUS_BACKEND_CONFIG_H_ */
