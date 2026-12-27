#pragma once

#include <cstddef>
#include <cstdint>
#include <initializer_list>
#include <memory>
#include <stdexcept>
#include <string>
#include <string_view>
#include <type_traits>
#include <utility>
#include <variant>
#include <vector>

namespace xiya::json {

enum class Field { String, Int, UInt, Bool };

// 同一个编译结果的固定字节和字段偏移由模板、已生成的正文和预填槽共享。
struct JsonLayout {
    struct Slot { std::size_t offset; Field field; };
    std::uint64_t id = 0;
    std::size_t reserve = 0;
    std::string fixed;
    std::vector<Slot> slots;
};
using JsonPlan = std::shared_ptr<const JsonLayout>;

// 只有 JsonTemplate 可以写入。一个缓冲区只供一个生产者使用，发送结束后才可复用。
class JsonBody final {
public:
    explicit JsonBody(std::size_t reserve) { bytes_.reserve(reserve); }
    JsonBody(JsonBody&& other) noexcept { swap(other); }
    JsonBody& operator=(JsonBody&& other) noexcept {
        if (this != &other) {
            swap(other);
            other.reset();
        }
        return *this;
    }
    JsonPlan plan() const noexcept { return plan_; }
    // 预填状态只有固定片段，没有合法的模板编号，不能直接投递。
    void prefill(JsonPlan plan);
    void copy_from(const JsonBody& body);

    const char* c_str() const noexcept { return template_id_ ? bytes_.c_str() : ""; }
    std::size_t size() const noexcept { return template_id_ ? bytes_.size() : 0; }
    std::uint64_t template_id() const noexcept { return template_id_; }
    std::string_view view() const noexcept { return template_id_ ? std::string_view(bytes_) : std::string_view{}; }

private:
    void swap(JsonBody& other) noexcept {
        bytes_.swap(other.bytes_);
        scratch_.swap(other.scratch_);
        widths_.swap(other.widths_);
        plan_.swap(other.plan_);
        std::swap(template_id_, other.template_id_);
    }
    void reset() noexcept {
        template_id_ = 0;
        plan_.reset();
        bytes_.clear();
        widths_.clear();
    }
    std::string bytes_, scratch_;
    std::vector<std::size_t> widths_;
    JsonPlan plan_;
    std::uint64_t template_id_ = 0; // 进程内模板身份，不随正文上网
    friend class JsonTemplate;
};

class JsonTemplate final {
public:
    // 定义只在编译时使用，键名及常量都由树持有。数组的长度固定。
    class Node {
    public:
        using Member = std::pair<std::string, Node>;
        Node(std::initializer_list<Member> members);
        static Node array(std::initializer_list<Node> elements);

        Node(Field field);
        Node(std::string_view text);
        Node(const std::string& text) : Node(std::string_view(text)) {}
        Node(const char* text);
        Node(std::nullptr_t) : literal_("null") {}
        template<class T, std::enable_if_t<std::is_integral_v<T>, int> = 0>
        Node(T value) {
            if constexpr (std::is_same_v<T, bool>) literal_ = value ? "true" : "false";
            else literal_ = std::to_string(value);
        }

    private:
        enum class Kind { Object, Array, Literal, Slot };
        Kind kind_ = Kind::Literal;
        Field field_ = Field::String;
        std::string literal_;
        std::vector<std::string> keys_;
        std::vector<Node> children_;
        friend class JsonTemplate;
    };

    JsonTemplate(const JsonTemplate&) = default;
    JsonTemplate& operator=(const JsonTemplate&) = delete;
    static JsonTemplate compile(const Node& root, std::size_t max_bytes = 65536);
    std::size_t field_count() const noexcept { return layout_->slots.size(); }
    JsonPlan plan() const noexcept { return layout_; }
    std::size_t max_bytes() const noexcept { return limit_; }

    // 按树的声明顺序填值。类型/编码错误抛 invalid_argument，超限抛 length_error。
    template<class... Args>
    JsonBody build(const Args&... args) const {
        JsonBody body(layout_->reserve);
        build_into(body, args...);
        return body;
    }

    template<class... Args>
    void build_into(JsonBody& body, const Args&... args) const {
        try {
            render(body, {Value(args)...});
            body.template_id_ = layout_->id;
        } catch (...) {
            body.reset(); // 参数错误、分配失败或超限均不得留下可发送的正文。
            throw;
        }
    }

private:
    // 字符串仅在一次 render 内借用，不能将任意原始 JSON 作为一个字段插入。
    struct Value {
        std::variant<std::string_view, std::int64_t, std::uint64_t, bool> data;
        Value(std::string_view s) : data(s) {}
        Value(const std::string& s) : data(std::string_view(s)) {}
        Value(const char* s) : data(s ? std::string_view(s) : std::string_view()) {
            if (!s) throw std::invalid_argument("null JSON string");
        }
        template<class T, std::enable_if_t<std::is_integral_v<T>, int> = 0>
        Value(T v) {
            if constexpr (std::is_same_v<T, bool>) data = v;
            else if constexpr (std::is_signed_v<T>) data = static_cast<std::int64_t>(v);
            else data = static_cast<std::uint64_t>(v);
        }
    };
    explicit JsonTemplate(std::size_t limit) : limit_(limit) {}
    void emit(const Node& node, unsigned depth);
    void render(JsonBody& body, std::initializer_list<Value> values) const;

    std::size_t limit_;
    std::shared_ptr<JsonLayout> layout_ = std::make_shared<JsonLayout>();
};

} // namespace xiya::json
