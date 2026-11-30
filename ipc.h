#ifndef K22_IPC_H
#define K22_IPC_H

#include <limits.h>
#include <stdint.h>
#include <sys/types.h>

/* Fixed rendezvous keys. IPC_CREAT | IPC_EXCL prevents silently joining an
 * older run; start owns creation and removal of both objects. */
#define K22_SHM_KEY ((key_t)0x4b2201)
#define K22_SEM_KEY ((key_t)0x4b2202)

#define K22_MAGIC UINT32_C(0x4b32324f)
#define K22_VERSION 1
#define K22_CHILDREN 3
#define K22_MAILBOX_COUNT 8
#define K22_MAILBOX_SEM_COUNT (K22_MAILBOX_COUNT * 2)
#define K22_SEM_COUNT K22_MAILBOX_SEM_COUNT
#define K22_MAX_TEXT 1024

enum k22_mailbox_id {
    K22_P1_TO_ENC1 = 0,
    K22_ENC1_TO_P1,
    K22_ENC1_TO_CHAN,
    K22_CHAN_TO_ENC1,
    K22_CHAN_TO_ENC2,
    K22_ENC2_TO_CHAN,
    K22_ENC2_TO_P2,
    K22_P2_TO_ENC2
};

enum k22_message_type {
    K22_DATA = 1,
    K22_ACK,
    K22_NACK,
    K22_TERM
};

struct k22_message {
    uint32_t type;
    uint32_t payload_len;
    uint64_t sequence;
    uint32_t checksum_len;
    char payload[K22_MAX_TEXT + 1];
    char checksum[17];
};

struct k22_mailbox {
    struct k22_message message;
};

struct k22_shared {
    uint32_t magic;
    uint32_t version;
    int initialized;
    int shutting_down;
    pid_t manager_pid;
    double corruption_probability;
    int max_attempts;
    struct k22_mailbox mailboxes[K22_MAILBOX_COUNT];
};

static inline unsigned k22_empty_sem(enum k22_mailbox_id id)
{
    return (unsigned)id * 2U;
}

static inline unsigned k22_full_sem(enum k22_mailbox_id id)
{
    return (unsigned)id * 2U + 1U;
}

#endif
