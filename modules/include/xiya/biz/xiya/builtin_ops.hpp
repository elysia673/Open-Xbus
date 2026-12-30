#pragma once

// The operation order determines method_id.
namespace xiya::biz::xiya::builtin {
inline constexpr auto device = "device";
namespace op {
inline constexpr auto read = "read";
inline constexpr auto read_system = "read.system";
} // namespace op
inline constexpr const char* device_ops[] = {op::read, op::read_system};
} // namespace xiya::biz::xiya::builtin
