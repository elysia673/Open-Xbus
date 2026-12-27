#include <xiya/json/template.hpp>
#include <xiya/json/writer.h>

#include <algorithm>
#include <atomic>
#include <charconv>
#include <cstring>
#include <functional>
#include <unordered_set>

namespace xiya::json {
namespace {
using View = std::string_view;

void append(std::string& out, View text, std::size_t limit) {
    if (text.size() > limit - out.size()) throw std::length_error("JSON template size limit");
    out.append(text.data(), text.size());
}

// 禁止过长编码、孤立续字节、代理码点和 U+10FFFF 以上的码点。
unsigned utf8_width(const unsigned char* p, std::size_t remaining) {
    const unsigned c = p[0];
    const unsigned width = c < 0xe0 ? 2 : c < 0xf0 ? 3 : 4;
    if (c < 0xc2 || c > 0xf4 || remaining < width ||
        (c == 0xe0 && p[1] < 0xa0) || (c == 0xed && p[1] >= 0xa0) ||
        (c == 0xf0 && p[1] < 0x90) || (c == 0xf4 && p[1] >= 0x90))
        throw std::invalid_argument("invalid UTF-8 in JSON string");
    for (unsigned i = 1; i < width; ++i)
        if ((p[i] & 0xc0) != 0x80) throw std::invalid_argument("invalid UTF-8 in JSON string");
    return width;
}

// 每次跳过 8 个无需转义的 ASCII 字节。memcpy 允许未对齐读取，不跨越输入边界。
// 检查每字节的最高位：非 ASCII、减 0x20 下溢、异或引号或反斜线后为零都回到逐字节路径。
bool plain_ascii(const unsigned char* p) {
    std::uint64_t word;
    std::memcpy(&word, p, sizeof word);
    constexpr auto ones = UINT64_C(0x0101010101010101);
    constexpr auto high = UINT64_C(0x8080808080808080);
    const auto quote = word ^ (ones * '"');
    const auto slash = word ^ (ones * '\\');
    return ((word | (word - ones * 32) | (quote - ones) | (slash - ones)) & high) == 0;
}

void quoted(std::string& out, View text, std::size_t limit) {
    if (limit - out.size() < 2 || text.size() > limit - out.size() - 2)
        throw std::length_error("JSON string size limit");
    out.push_back('"');
    const auto* p = reinterpret_cast<const unsigned char*>(text.data());
    std::size_t start = 0;
    for (std::size_t i = 0; i < text.size();) {
        if (text.size() - i >= 8 && plain_ascii(p + i)) { i += 8; continue; }
        const unsigned c = p[i];
        if (c >= 0x80) { i += utf8_width(p + i, text.size() - i); continue; }
        if (c >= 32 && c != '"' && c != '\\') { ++i; continue; }
        append(out, text.substr(start, i - start), limit);
        start = ++i;
        switch (c) {
        case '"': append(out, "\\\"", limit); break;
        case '\\': append(out, "\\\\", limit); break;
        case '\b': append(out, "\\b", limit); break;
        case '\f': append(out, "\\f", limit); break;
        case '\n': append(out, "\\n", limit); break;
        case '\r': append(out, "\\r", limit); break;
        case '\t': append(out, "\\t", limit); break;
        default: {
            constexpr char hex[] = "0123456789abcdef";
            const char esc[] = {'\\', 'u', '0', '0', hex[c >> 4], hex[c & 15]};
            append(out, View(esc, sizeof esc), limit);
        }
        }
    }
    if (start < text.size()) append(out, text.substr(start), limit);
    append(out, "\"", limit);
}

template<class T>
void number(std::string& out, T n, std::size_t limit) {
    char digits[24]; // signed / unsigned 64-bit decimal
    const auto end = std::to_chars(digits, digits + sizeof digits, n).ptr;
    append(out, View(digits, static_cast<std::size_t>(end - digits)), limit);
}
} // namespace

JsonTemplate::Node::Node(std::initializer_list<Member> members) : kind_(Kind::Object) {
    std::unordered_set<View> seen;
    for (const auto& member : members) {
        if (!seen.insert(member.first).second) throw std::invalid_argument("duplicate JSON key");
        keys_.push_back(member.first);
        children_.push_back(member.second);
    }
}

JsonTemplate::Node JsonTemplate::Node::array(std::initializer_list<Node> elements) {
    Node node{};
    node.kind_ = Kind::Array;
    node.children_ = elements;
    return node;
}

JsonTemplate::Node::Node(Field field) : kind_(Kind::Slot), field_(field) {
    if (field != Field::String && field != Field::Int && field != Field::UInt && field != Field::Bool)
        throw std::invalid_argument("unknown JSON field type");
}

JsonTemplate::Node::Node(View text) {
    quoted(literal_, text, literal_.max_size());
}

JsonTemplate::Node::Node(const char* text)
    : Node(text ? View(text) : throw std::invalid_argument("null JSON string")) {}

JsonTemplate JsonTemplate::compile(const Node& root, std::size_t max_bytes) {
    if (!max_bytes) throw std::invalid_argument("empty JSON budget");
    static std::atomic<std::uint64_t> next_id{1};
    JsonTemplate plan(max_bytes);
    plan.layout_->id = next_id.fetch_add(1, std::memory_order_relaxed);
    plan.emit(root, 0);
    // 每个槽至少占一字节，避免不可能成功的模板。
    std::size_t minimum = plan.layout_->fixed.size();
    for (const auto& slot : plan.layout_->slots) {
        const unsigned n = slot.field == Field::String ? 2 : slot.field == Field::Bool ? 4 : 1;
        if (n > max_bytes - minimum) throw std::length_error("JSON template size limit");
        minimum += n;
    }
    plan.layout_->reserve = std::min(max_bytes, plan.layout_->fixed.size() + plan.layout_->slots.size() * 24);
    return plan;
}

void JsonTemplate::emit(const Node& node, unsigned depth) {
    if (node.kind_ == Node::Kind::Literal) {
        if (node.literal_.empty()) throw std::invalid_argument("empty JSON literal");
        return append(layout_->fixed, node.literal_, limit_);
    }
    if (node.kind_ == Node::Kind::Slot) {
        layout_->slots.push_back({layout_->fixed.size(), node.field_});
        return;
    }
    if (depth >= XJSON_MAX_DEPTH) throw std::length_error("JSON template nesting limit");
    const bool object = node.kind_ == Node::Kind::Object;
    append(layout_->fixed, object ? "{" : "[", limit_);
    for (std::size_t i = 0; i < node.children_.size(); ++i) {
        if (i) append(layout_->fixed, ",", limit_);
        if (object) {
            quoted(layout_->fixed, node.keys_[i], limit_);
            append(layout_->fixed, ":", limit_);
        }
        emit(node.children_[i], depth + 1);
    }
    append(layout_->fixed, object ? "}" : "]", limit_);
}

void JsonBody::prefill(JsonPlan plan) {
    if (!plan) throw std::invalid_argument("missing JSON plan");
    reset();
    bytes_.reserve(plan->reserve);
    bytes_.assign(plan->fixed);
    widths_.assign(plan->slots.size(), 0);
    plan_ = std::move(plan);
}

void JsonBody::copy_from(const JsonBody& src) {
    if (!src.template_id_) throw std::invalid_argument("unbuilt JSON body");
    if (&src == this) return;
    try {
        if (plan_ != src.plan_) {
            bytes_ = src.bytes_;
            widths_ = src.widths_;
            plan_ = src.plan_;
        } else {
            std::size_t dynamic = 0;
            for (std::size_t i = 0; i < widths_.size(); ++i) {
                auto pos = plan_->slots[i].offset + dynamic;
                auto width = src.widths_[i];
                if (widths_[i] == width)
                    std::memcpy(bytes_.data() + pos, src.bytes_.data() + pos, width);
                else bytes_.replace(pos, widths_[i], src.bytes_, pos, width);
                widths_[i] = width;
                dynamic += width;
            }
        }
        template_id_ = src.template_id_;
    } catch (...) { reset(); throw; }
}

void JsonTemplate::render(JsonBody& body, std::initializer_list<Value> values) const {
    if (values.size() != layout_->slots.size()) throw std::invalid_argument("JSON field count mismatch");
    auto& out = body.bytes_;
    // 输入借用上一条正文时，在独立缓冲区完成组装，避免覆盖尚未读取的字符。
    if (!out.empty()) {
        const std::less<const char*> less;
        for (const auto& value : values) {
            const auto* text = std::get_if<View>(&value.data);
            if (text && !text->empty() && !less(text->data(), out.data()) &&
                !less(out.data() + out.size(), text->data())) {
                JsonBody temp(layout_->reserve);
                render(temp, values);
                body = std::move(temp);
                return;
            }
        }
    }
    const bool reuse = body.plan_ == layout_;
    if (!reuse) {
        body.reset();
        body.widths_.resize(layout_->slots.size());
    }
    auto encode = [&](const JsonLayout::Slot& slot, const Value& value, std::string& dst) {
        const auto& v = value.data;
        switch (slot.field) {
        case Field::String:
            if (auto p = std::get_if<View>(&v)) { quoted(dst, *p, limit_); return; }
            break;
        case Field::Int:
            if (auto p = std::get_if<std::int64_t>(&v)) { number(dst, *p, limit_); return; }
            break;
        case Field::UInt:
            if (auto p = std::get_if<std::uint64_t>(&v)) { number(dst, *p, limit_); return; }
            break;
        case Field::Bool:
            if (auto p = std::get_if<bool>(&v)) { append(dst, *p ? "true" : "false", limit_); return; }
            break;
        }
        throw std::invalid_argument("JSON field type mismatch");
    };
    auto value = values.begin();
    std::size_t dynamic = 0, fixed = 0;
    for (std::size_t i = 0; i < layout_->slots.size(); ++i) {
        const auto& slot = layout_->slots[i];
        auto& width = body.widths_[i];
        if (reuse) {
            auto& encoded = body.scratch_;
            encoded.clear();
            encode(slot, *value++, encoded);
            if (encoded.size() > limit_ - layout_->fixed.size() - dynamic)
                throw std::length_error("JSON template size limit");
            auto offset = slot.offset + dynamic;
            if (width == encoded.size()) std::memcpy(out.data() + offset, encoded.data(), width);
            else out.replace(offset, width, encoded);
            width = encoded.size();
        } else {
            append(out, View(layout_->fixed).substr(fixed, slot.offset - fixed), limit_);
            fixed = slot.offset;
            auto start = out.size();
            encode(slot, *value++, out);
            width = out.size() - start;
        }
        dynamic += width;
    }
    if (!reuse) append(out, View(layout_->fixed).substr(fixed), limit_);
    body.plan_ = layout_;
}

} // namespace xiya::json
