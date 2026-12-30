#ifndef XIYA_KERNEL_TRANSPORT_POSIX_H
#define XIYA_KERNEL_TRANSPORT_POSIX_H

#include <sys/socket.h>
#include <poll.h>

#define xb_io_send send
#define xb_io_recv recv
#define xb_io_sendmsg sendmsg
#define xb_io_recvmsg recvmsg
#define xb_io_poll poll

#endif
