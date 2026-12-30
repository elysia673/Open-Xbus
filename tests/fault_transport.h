#include "kernel/transport_posix.h"
#undef xb_io_send
ssize_t xb_io_send(int fd, const void *buf, size_t len, int flags);
#undef xb_io_sendmsg
ssize_t xb_io_sendmsg(int fd, const struct msghdr *msg, int flags);
