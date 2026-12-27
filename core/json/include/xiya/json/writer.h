#pragma once

#include <stddef.h>
#include <stdint.h>

#ifdef __cplusplus
extern "C" {
#endif

#define XJSON_DEFAULT_MAX_BYTES (64u * 1024u)
#define XJSON_MAX_DEPTH 32u

typedef enum xjson_code {
    XJSON_OK = 0,
    XJSON_ERR_NOMEM = -1,
    XJSON_ERR_LIMIT = -2,
    XJSON_ERR_STATE = -3,
    XJSON_ERR_ARG = -4
} xjson_code;

typedef struct xjson_writer xjson_writer;

xjson_writer *xjson_writer_create(size_t max_bytes);
void xjson_writer_destroy(xjson_writer *writer);
xjson_code xjson_writer_status(const xjson_writer *writer);
xjson_code xjson_writer_finish(xjson_writer *writer, char **out_json);

xjson_code xjson_object_begin(xjson_writer *writer);
xjson_code xjson_object_end(xjson_writer *writer);
xjson_code xjson_array_begin(xjson_writer *writer);
xjson_code xjson_array_end(xjson_writer *writer);

xjson_code xjson_key_object_begin(xjson_writer *writer, const char *key);
xjson_code xjson_key_array_begin(xjson_writer *writer, const char *key);

xjson_code xjson_string(xjson_writer *writer, const char *value);
xjson_code xjson_int64(xjson_writer *writer, int64_t value);
xjson_code xjson_bool(xjson_writer *writer, int value);
xjson_code xjson_null(xjson_writer *writer);
xjson_code xjson_raw_trusted(xjson_writer *writer, const char *json);

xjson_code xjson_key_string(xjson_writer *writer, const char *key, const char *value);
xjson_code xjson_key_int64(xjson_writer *writer, const char *key, int64_t value);
xjson_code xjson_key_bool(xjson_writer *writer, const char *key, int value);
xjson_code xjson_key_null(xjson_writer *writer, const char *key);
xjson_code xjson_key_raw_trusted(xjson_writer *writer, const char *key, const char *json);

#ifdef __cplusplus
}
#endif
