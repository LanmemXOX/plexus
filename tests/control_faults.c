/* Link only into the regression daemon. Force the first replies through
 * EINTR and EAGAIN without changing any production control paths. */
#include <errno.h>
#include <signal.h>
#include <stdlib.h>
#include <sys/socket.h>

ssize_t __real_send(int fd, const void *buf, size_t size, int flags);
ssize_t __real_sendmsg(int fd, const struct msghdr *msg, int flags);

static int inject(unsigned *attempt)
{
    if (!getenv("PLX_TEST_REPLIES") || *attempt >= 2u) {
        return 0;
    }
    errno = (*attempt)++ == 0u ? EINTR : EAGAIN;
    return 1;
}

ssize_t __wrap_send(int fd, const void *buf, size_t size, int flags)
{
    static unsigned attempt;
    return inject(&attempt) ? -1 : __real_send(fd, buf, size, flags);
}

ssize_t __wrap_sendmsg(int fd, const struct msghdr *msg, int flags)
{
    static unsigned attempt;
    if (getenv("PLX_TEST_EXIT_DURING_MAP")) {
        /* The network worker is blocked in recvmsg on this request. */
        (void)raise(SIGTERM);
        errno = EAGAIN;
        return -1;
    }
    return inject(&attempt) ? -1 : __real_sendmsg(fd, msg, flags);
}
