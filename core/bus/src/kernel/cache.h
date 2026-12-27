#ifndef XIYA_KERNEL_CACHE_H
#define XIYA_KERNEL_CACHE_H

/* 数组基址和步长都要对齐。其他行宽的平台可在编译时覆盖。 */
#ifndef XB_CACHE_LINE
#if defined(__APPLE__) && defined(__aarch64__)
#define XB_CACHE_LINE 128u
#else
#define XB_CACHE_LINE 64u
#endif
#endif
_Static_assert(XB_CACHE_LINE >= 64 && !(XB_CACHE_LINE & (XB_CACHE_LINE - 1)),
               "XB_CACHE_LINE must be a power of two >= 64");

#endif
