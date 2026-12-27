/* xiya/bus/bus.h — 模块总线（纯 C / C ABI）总入口
 *
 * ============================================================================
 *  框架心智模型（先读这里, 再看各分头）
 * ============================================================================
 *  三个角色:
 *    • Broker  —— 总线进程, 只按地址路由消息 (bus_broker.h)
 *    • Module  —— 处理请求的角色, handler 收一个 xbus_request (bus_module.h)
 *    • Client  —— 发请求的角色, 用 xbus_message + channel (bus_client.h / bus_message.h)
 *
 *  一条协议: 内部线上全是二进制帧 (48B header + extension + TLV payload), 单帧上限 64K。
 *
 *  一道缝:  JSON/REST 只出现在边缘的 C++ 接入层, 经接入钩子接进 broker (bus_access.h)。
 *           broker 内部不解析 JSON。
 *
 *  一条请求怎么流:
 *    Client --REQUEST--> Broker --按 dst 路由--> Module.handler
 *    Client <--REPLY---- Broker <---设响应------- Module
 *    (NOTIFY 单向, 不回包; 模块可 defer 后自己异步回 REPLY)
 *
 *  错误约定: 所有 API 只返回 xbus_code 枚举 (0=成功, 负数=错误); 文案/JSON-RPC/HTTP 码
 *           全由 xbus_code_table 查表派生, 不传错误结构体 (bus_error.h)。
 *
 * ============================================================================
 *  头文件地图（本头是 umbrella, include 它即得到全部; 也可按需只 include 分头）
 * ============================================================================
 *    bus_defs.h     核心常量 / verb 位 / capability 位 / ABI 版本 / 句柄前置声明
 *    bus_error.h    错误码 + 错误分类 (true/false/abort) + 查表
 *    bus_message.h  消息种类 + xbus_message (客户端载体)
 *    bus_module.h   模块侧: xbus_request + handler + xbus_module + 注册
 *    bus_client.h   客户端侧: client_open + channel 操作 (write/call/read/close...)
 *    bus_stream.h   双向字节流、窗口与自动分块上限
 *    bus_broker.h   Broker: 生命周期 + 四传输 listen + 统计内省
 *    bus_trace.h    可选本地追踪接口（XBUS_ENABLE_TRACE）
 *    bus_access.h   接入缝: HTTP/UDP 协议解析钩子
 *
 *  C++ 便利层 (语法糖, 非独立机制) 见 xiya/bus/bus.hpp。
 * ============================================================================
 */
#ifndef XIYA_BUS_H
#define XIYA_BUS_H

#include <xiya/bus/bus_defs.h>
#include <xiya/bus/bus_error.h>
#include <xiya/bus/bus_message.h>
#include <xiya/bus/bus_module.h>
#include <xiya/bus/bus_client.h>
#include <xiya/bus/bus_stream.h>
#include <xiya/bus/bus_broker.h>
#include <xiya/bus/bus_access.h>
#ifdef XBUS_ENABLE_TRACE
#include <xiya/bus/bus_trace.h>
#endif

#endif /* XIYA_BUS_H */
