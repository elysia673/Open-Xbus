#include <xiya/json/writer.h>

#include <stdlib.h>
#include <string.h>

typedef struct {
    unsigned char object;
    size_t count;
} xjson_frame;

struct xjson_writer {
    char *data;
    size_t len;
    size_t cap;
    size_t max_bytes;
    xjson_code code;
    xjson_frame stack[XJSON_MAX_DEPTH];
    size_t depth;
    int root_done;
};

static xjson_code fail(xjson_writer *w, xjson_code code) {
    if (w != NULL && w->code == XJSON_OK) w->code = code;
    return w != NULL ? w->code : XJSON_ERR_ARG;
}

static xjson_code reserve(xjson_writer *w, size_t extra) {
    if (w->code != XJSON_OK) return w->code;
    if (extra > SIZE_MAX - w->len - 1u) return fail(w, XJSON_ERR_LIMIT);
    const size_t need = w->len + extra + 1u;
    if (need > w->max_bytes) return fail(w, XJSON_ERR_LIMIT);
    if (need <= w->cap) return XJSON_OK;

    size_t cap = w->cap;
    while (cap < need) {
        if (cap > w->max_bytes / 2u) {
            cap = w->max_bytes;
            break;
        }
        cap *= 2u;
    }
    char *next = (char *)realloc(w->data, cap);
    if (next == NULL) return fail(w, XJSON_ERR_NOMEM);
    w->data = next;
    w->cap = cap;
    return XJSON_OK;
}

static xjson_code append_char(xjson_writer *w, char ch) {
    const xjson_code rc = reserve(w, 1u);
    if (rc != XJSON_OK) return rc;
    w->data[w->len++] = ch;
    return XJSON_OK;
}

static xjson_code append_bytes(xjson_writer *w, const char *text, size_t n) {
    const xjson_code rc = reserve(w, n);
    if (rc != XJSON_OK) return rc;
    memcpy(w->data + w->len, text, n);
    w->len += n;
    return XJSON_OK;
}

static int escaped_length(const char *text, size_t *out) {
    size_t n = 0;
    for (const unsigned char *p = (const unsigned char *)text; *p != 0; ++p) {
        size_t add = 1u;
        if (*p == '"' || *p == '\\') add = 2u;
        else if (*p < 0x20u) {
            add = (*p == '\b' || *p == '\f' || *p == '\n' ||
                   *p == '\r' || *p == '\t') ? 2u : 6u;
        }
        if (n > SIZE_MAX - add) return 0;
        n += add;
    }
    *out = n;
    return 1;
}

static void append_escaped(xjson_writer *w, const char *text) {
    static const char hex[] = "0123456789abcdef";
    for (const unsigned char *p = (const unsigned char *)text; *p != 0; ++p) {
        const unsigned char ch = *p;
        if (ch == '"' || ch == '\\') {
            w->data[w->len++] = '\\';
            w->data[w->len++] = (char)ch;
        } else if (ch < 0x20u) {
            switch (ch) {
                case '\b': w->data[w->len++] = '\\'; w->data[w->len++] = 'b'; break;
                case '\f': w->data[w->len++] = '\\'; w->data[w->len++] = 'f'; break;
                case '\n': w->data[w->len++] = '\\'; w->data[w->len++] = 'n'; break;
                case '\r': w->data[w->len++] = '\\'; w->data[w->len++] = 'r'; break;
                case '\t': w->data[w->len++] = '\\'; w->data[w->len++] = 't'; break;
                default:
                    w->data[w->len++] = '\\';
                    w->data[w->len++] = 'u';
                    w->data[w->len++] = '0';
                    w->data[w->len++] = '0';
                    w->data[w->len++] = hex[ch >> 4u];
                    w->data[w->len++] = hex[ch & 0x0fu];
                    break;
            }
        } else {
            w->data[w->len++] = (char)ch;
        }
    }
}

static xjson_code append_string(xjson_writer *w, const char *text) {
    size_t n = 0;
    if (!escaped_length(text, &n)) return fail(w, XJSON_ERR_LIMIT);
    if (n > SIZE_MAX - 2u) return fail(w, XJSON_ERR_LIMIT);
    const xjson_code rc = reserve(w, n + 2u);
    if (rc != XJSON_OK) return rc;
    w->data[w->len++] = '"';
    append_escaped(w, text);
    w->data[w->len++] = '"';
    return XJSON_OK;
}

static xjson_code value_prefix(xjson_writer *w, const char *key) {
    if (w->depth == 0) {
        if (w->root_done || key != NULL) return fail(w, XJSON_ERR_STATE);
        return XJSON_OK;
    }

    xjson_frame *frame = &w->stack[w->depth - 1u];
    if (frame->object != 0) {
        if (key == NULL) return fail(w, XJSON_ERR_STATE);
        if (frame->count != 0 && append_char(w, ',') != XJSON_OK) return w->code;
        if (append_string(w, key) != XJSON_OK) return w->code;
        if (append_char(w, ':') != XJSON_OK) return w->code;
    } else {
        if (key != NULL) return fail(w, XJSON_ERR_STATE);
        if (frame->count != 0 && append_char(w, ',') != XJSON_OK) return w->code;
    }
    ++frame->count;
    return XJSON_OK;
}

static xjson_code begin_container(xjson_writer *w, const char *key, int object) {
    if (w == NULL) return XJSON_ERR_ARG;
    if (w->code != XJSON_OK) return w->code;
    if (w->depth >= XJSON_MAX_DEPTH) return fail(w, XJSON_ERR_LIMIT);
    if (w->depth == 0 && w->root_done) return fail(w, XJSON_ERR_STATE);
    if (w->depth != 0) {
        const xjson_frame *top = &w->stack[w->depth - 1u];
        if ((top->object != 0 && key == NULL) || (top->object == 0 && key != NULL))
            return fail(w, XJSON_ERR_STATE);
    }
    const xjson_code rc = value_prefix(w, key);
    if (rc != XJSON_OK) return rc;
    if (append_char(w, object != 0 ? '{' : '[') != XJSON_OK) return w->code;
    w->stack[w->depth].object = (unsigned char)(object != 0);
    w->stack[w->depth].count = 0;
    ++w->depth;
    return XJSON_OK;
}

static xjson_code end_container(xjson_writer *w, int object) {
    if (w == NULL) return XJSON_ERR_ARG;
    if (w->code != XJSON_OK) return w->code;
    if (w->depth == 0) return fail(w, XJSON_ERR_STATE);
    if ((w->stack[w->depth - 1u].object != 0) != (object != 0))
        return fail(w, XJSON_ERR_STATE);
    const xjson_code rc = append_char(w, object != 0 ? '}' : ']');
    if (rc != XJSON_OK) return rc;
    --w->depth;
    if (w->depth == 0) w->root_done = 1;
    return XJSON_OK;
}

static xjson_code scalar_prefix(xjson_writer *w, const char *key) {
    if (w == NULL) return XJSON_ERR_ARG;
    if (w->code != XJSON_OK) return w->code;
    if (w->depth == 0) return fail(w, XJSON_ERR_STATE);
    return value_prefix(w, key);
}

static xjson_code append_int64(xjson_writer *w, int64_t value) {
    char reverse[20];
    size_t n = 0;
    uint64_t magnitude = value < 0
                             ? (uint64_t)(-(value + 1)) + 1u
                             : (uint64_t)value;
    do {
        reverse[n++] = (char)('0' + magnitude % 10u);
        magnitude /= 10u;
    } while (magnitude != 0);

    char text[21];
    size_t out = 0;
    if (value < 0) text[out++] = '-';
    while (n != 0) text[out++] = reverse[--n];
    return append_bytes(w, text, out);
}

xjson_writer *xjson_writer_create(size_t max_bytes) {
    if (max_bytes == 0) max_bytes = XJSON_DEFAULT_MAX_BYTES;
    if (max_bytes < 8u) return NULL;
    xjson_writer *w = (xjson_writer *)calloc(1u, sizeof(*w));
    if (w == NULL) return NULL;
    w->max_bytes = max_bytes;
    w->cap = max_bytes < 256u ? max_bytes : 256u;
    w->data = (char *)malloc(w->cap);
    if (w->data == NULL) {
        free(w);
        return NULL;
    }
    w->data[0] = '\0';
    return w;
}

void xjson_writer_destroy(xjson_writer *writer) {
    if (writer == NULL) return;
    free(writer->data);
    free(writer);
}

xjson_code xjson_writer_status(const xjson_writer *writer) {
    return writer != NULL ? writer->code : XJSON_ERR_ARG;
}

xjson_code xjson_writer_finish(xjson_writer *writer, char **out_json) {
    if (out_json == NULL) return XJSON_ERR_ARG;
    *out_json = NULL;
    if (writer == NULL) return XJSON_ERR_ARG;

    xjson_code rc = writer->code;
    if (rc == XJSON_OK && !writer->root_done) rc = XJSON_ERR_STATE;
    if (rc == XJSON_OK && reserve(writer, 0u) != XJSON_OK) rc = writer->code;
    if (rc != XJSON_OK) {
        xjson_writer_destroy(writer);
        return rc;
    }

    writer->data[writer->len] = '\0';
    *out_json = writer->data;
    free(writer);
    return XJSON_OK;
}

xjson_code xjson_object_begin(xjson_writer *writer) {
    return begin_container(writer, NULL, 1);
}

xjson_code xjson_object_end(xjson_writer *writer) {
    return end_container(writer, 1);
}

xjson_code xjson_array_begin(xjson_writer *writer) {
    return begin_container(writer, NULL, 0);
}

xjson_code xjson_array_end(xjson_writer *writer) {
    return end_container(writer, 0);
}

xjson_code xjson_key_object_begin(xjson_writer *writer, const char *key) {
    if (key == NULL) return fail(writer, XJSON_ERR_ARG);
    return begin_container(writer, key, 1);
}

xjson_code xjson_key_array_begin(xjson_writer *writer, const char *key) {
    if (key == NULL) return fail(writer, XJSON_ERR_ARG);
    return begin_container(writer, key, 0);
}

xjson_code xjson_string(xjson_writer *writer, const char *value) {
    if (value == NULL) return fail(writer, XJSON_ERR_ARG);
    const xjson_code rc = scalar_prefix(writer, NULL);
    if (rc != XJSON_OK) return rc;
    return append_string(writer, value);
}

xjson_code xjson_int64(xjson_writer *writer, int64_t value) {
    const xjson_code rc = scalar_prefix(writer, NULL);
    if (rc != XJSON_OK) return rc;
    return append_int64(writer, value);
}

xjson_code xjson_bool(xjson_writer *writer, int value) {
    const xjson_code rc = scalar_prefix(writer, NULL);
    if (rc != XJSON_OK) return rc;
    return append_bytes(writer, value != 0 ? "true" : "false", value != 0 ? 4u : 5u);
}

xjson_code xjson_null(xjson_writer *writer) {
    const xjson_code rc = scalar_prefix(writer, NULL);
    if (rc != XJSON_OK) return rc;
    return append_bytes(writer, "null", 4u);
}

xjson_code xjson_raw_trusted(xjson_writer *writer, const char *json) {
    if (json == NULL) return fail(writer, XJSON_ERR_ARG);
    const xjson_code rc = scalar_prefix(writer, NULL);
    if (rc != XJSON_OK) return rc;
    return append_bytes(writer, json, strlen(json));
}

xjson_code xjson_key_string(xjson_writer *writer, const char *key, const char *value) {
    if (key == NULL || value == NULL) return fail(writer, XJSON_ERR_ARG);
    const xjson_code rc = scalar_prefix(writer, key);
    if (rc != XJSON_OK) return rc;
    return append_string(writer, value);
}

xjson_code xjson_key_int64(xjson_writer *writer, const char *key, int64_t value) {
    if (key == NULL) return fail(writer, XJSON_ERR_ARG);
    const xjson_code rc = scalar_prefix(writer, key);
    if (rc != XJSON_OK) return rc;
    return append_int64(writer, value);
}

xjson_code xjson_key_bool(xjson_writer *writer, const char *key, int value) {
    if (key == NULL) return fail(writer, XJSON_ERR_ARG);
    const xjson_code rc = scalar_prefix(writer, key);
    if (rc != XJSON_OK) return rc;
    return append_bytes(writer, value != 0 ? "true" : "false", value != 0 ? 4u : 5u);
}

xjson_code xjson_key_null(xjson_writer *writer, const char *key) {
    if (key == NULL) return fail(writer, XJSON_ERR_ARG);
    const xjson_code rc = scalar_prefix(writer, key);
    if (rc != XJSON_OK) return rc;
    return append_bytes(writer, "null", 4u);
}

xjson_code xjson_key_raw_trusted(xjson_writer *writer, const char *key, const char *json) {
    if (key == NULL || json == NULL) return fail(writer, XJSON_ERR_ARG);
    const xjson_code rc = scalar_prefix(writer, key);
    if (rc != XJSON_OK) return rc;
    return append_bytes(writer, json, strlen(json));
}
