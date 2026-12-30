#include "connection.h"
#include <assert.h>
#include <string.h>

int xb_connections_full(const xb_connection_table *table) {
    return (size_t)table->count >= XB_CONNS_MAX;
}

/* 仅接入线程增加连接。预检容量之后，其余线程只能减少连接数。 */
void xb_connections_add(xb_connection_table *table, xb_conn *c) {
    assert(!xb_connections_full(table));
    c->connection_id = ++table->next_id;
    c->conn_slot = table->count;
    table->entries[table->count++] = c;
}

void xb_connections_remove(xb_connection_table *table, xb_conn *c) {
    assert(table->count && table->entries[c->conn_slot] == c);
    xb_conn *last = table->entries[--table->count];
    table->entries[c->conn_slot] = last;
    last->conn_slot = c->conn_slot;
    table->entries[table->count] = NULL;
}

/* 停机后一次性取出所有连接。由调用方退出锁后释放连接。 */
int xb_connections_drain(xb_connection_table *table, xb_conn **out) {
    int n = table->count;
    memcpy(out, table->entries, (size_t)n * sizeof(*out));
    memset(table->entries, 0, (size_t)n * sizeof(*out));
    table->count = 0;
    return n;
}
