#include "broker_internal.h"
#include <string.h>

xbus_code xbus_broker_set_scheduler(xbus_broker *b, xbus_scheduler policy) {
    if (!b || (policy != XBUS_ROUND_ROBIN && policy != XBUS_LEAST_CONNECTIONS))
        return XBUS_ERR_INVALID_ARG;
    if (atomic_load(&b->serve_active) || atomic_load(&b->cleaned) || atomic_load(&b->running) ||
        atomic_load(&b->listen_fd) >= 0 || b->connections.count) return XBUS_ERR_INVALID_STATE;
    b->scheduler = policy;
    return XBUS_OK;
}

xb_reactor *xb_select_reactor_locked(xbus_broker *b) {
    unsigned best = b->next_reactor++ % b->reactor_count;
    if (b->scheduler == XBUS_LEAST_CONNECTIONS) {
        /* live_count 仅 owner 可读。使用注册表中已发布的归属，平局时轮转。 */
        unsigned count[XBUS_BROKER_MAX_REACTORS] = {0};
        for (int i = 0; i < b->connections.count; ++i)
            ++count[b->connections.entries[i]->owner->index];
        unsigned start = best;
        for (unsigned i = 1; i < b->reactor_count; ++i) {
            unsigned candidate = (start + i) % b->reactor_count;
            if (count[candidate] < count[best]) best = candidate;
        }
    }
    return &b->reactors[best];
}

xbus_module_policy xb_module_policy_locked(const xbus_broker *b, const char *name) {
    for (unsigned i = 0; i < XB_MODULES_MAX; ++i)
        if (!strcmp(b->policies[i].name, name)) return b->policies[i].policy;
    return (xbus_module_policy){0};
}

static xbus_code check_policy_locked(xbus_broker *b, const xbus_module_policy *p) {
    if (atomic_load(&b->cleaned)) return XBUS_ERR_INVALID_STATE;
    if (p && (p->reactor_plus_one > b->reactor_count || p->max_pending > XB_PENDING_CAP ||
              p->max_streams > XB_MODULE_MAX_STREAMS || p->max_queue_bytes > XB_OUT_GLOBAL_MAX_BYTES ||
              p->caller_rate > XBUS_CALLER_RATE_LIMIT || p->caller_burst > XBUS_CALLER_RATE_LIMIT ||
              (p->caller_burst && !p->caller_rate) ||
              p->max_pending_per_caller > (p->max_pending ? p->max_pending : XB_PENDING_CAP) ||
              (p->fair_quantum_bytes && (p->fair_quantum_bytes < 256 || p->fair_quantum_bytes > XBUS_MAX_MESSAGE)) ||
              (p->control_weight && (!p->fair_quantum_bytes || p->control_weight > 16)) ||
              p->queue_high_bytes > (p->max_queue_bytes ? p->max_queue_bytes : XB_OUT_GLOBAL_MAX_BYTES) ||
              ((p->queue_low_bytes || p->queue_high_bytes) &&
               (!p->queue_low_bytes || p->queue_low_bytes >= p->queue_high_bytes)) ||
              (p->disable_stream && p->max_streams))) return XBUS_ERR_INVALID_ARG;
    return XBUS_OK;
}

xbus_code xbus_broker_check_module_policy(xbus_broker *b, const xbus_module_policy *p) {
    if (!b) return XBUS_ERR_INVALID_ARG;
    pthread_mutex_lock(&b->lock);
    xbus_code rc = check_policy_locked(b, p);
    pthread_mutex_unlock(&b->lock);
    return rc;
}

xbus_code xbus_broker_set_module_policy(xbus_broker *b, const char *name, const xbus_module_policy *p) {
    if (!b || !xb_name_fits(name) || !xb_module_name_ok(name) || !strcmp(name, "bus"))
        return XBUS_ERR_INVALID_ARG;
    pthread_mutex_lock(&b->lock);
    xbus_code rc = check_policy_locked(b, p);
    if (rc == XBUS_OK) {
        unsigned slot = XB_MODULES_MAX;
        for (unsigned i = 0; i < XB_MODULES_MAX; ++i) {
            if (!strcmp(b->policies[i].name, name)) { slot = i; break; }
            if (!b->policies[i].name[0]) slot = i;
        }
        if (slot < XB_MODULES_MAX) {
            xb_copy_name(b->policies[slot].name, p ? name : NULL);
            b->policies[slot].policy = p ? *p : (xbus_module_policy){0};
        } else if (p) rc = XBUS_ERR_UNAVAILABLE;
    }
    pthread_mutex_unlock(&b->lock);
    return rc;
}
