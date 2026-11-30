#define _POSIX_C_SOURCE 200809L
#include "services.h"

#include "ipc_util.h"

#include <errno.h>
#include <pthread.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>

struct worker_args {
    int semid;
    struct k22_shared *shared;
    enum k22_mailbox_id input;
    enum k22_mailbox_id output;
    int channel_worker;
    unsigned int random_seed;
};

static int is_shutting_down(struct k22_shared *shared)
{
    return __atomic_load_n(&shared->shutting_down, __ATOMIC_ACQUIRE);
}

static void wake_all_mailboxes(int semid)
{
    for (int i = 0; i < K22_MAILBOX_COUNT; ++i) {
        (void)k22_sem_change(semid, (unsigned short)k22_empty_sem((enum k22_mailbox_id)i), 1);
        (void)k22_sem_change(semid, (unsigned short)k22_full_sem((enum k22_mailbox_id)i), 1);
    }
}

static void begin_shutdown(struct worker_args *args)
{
    int was_shutting_down = __atomic_exchange_n(&args->shared->shutting_down, 1,
                                                 __ATOMIC_ACQ_REL);
    if (!was_shutting_down) {
        wake_all_mailboxes(args->semid);
    }
}

static uint64_t fnv1a(const char *text, size_t length)
{
    uint64_t hash = UINT64_C(14695981039346656037);
    for (size_t i = 0; i < length; ++i) {
        hash ^= (unsigned char)text[i];
        hash *= UINT64_C(1099511628211);
    }
    return hash;
}

static void make_checksum(struct k22_message *message)
{
    uint64_t hash = fnv1a(message->payload, message->payload_len);
    (void)snprintf(message->checksum, sizeof(message->checksum), "%016llx",
                   (unsigned long long)hash);
    message->checksum_len = 16;
}

static int checksum_matches(const struct k22_message *message)
{
    if (message->payload_len > K22_MAX_TEXT || message->checksum_len != 16 ||
        message->payload[message->payload_len] != '\0') {
        return 0;
    }
    for (size_t i = 0; i < 16; ++i) {
        char ch = message->checksum[i];
        if (!((ch >= '0' && ch <= '9') || (ch >= 'a' && ch <= 'f'))) {
            return 0;
        }
    }
    char expected[17];
    (void)snprintf(expected, sizeof(expected), "%016llx",
                   (unsigned long long)fnv1a(message->payload, message->payload_len));
    return memcmp(expected, message->checksum, 16) == 0;
}

static void corrupt_text(char *text, size_t length, double probability,
                         unsigned int *seed)
{
    for (size_t i = 0; i < length; ++i) {
        double draw = (double)rand_r(seed) / ((double)RAND_MAX + 1.0);
        if (draw < probability) {
            unsigned char original = (unsigned char)text[i];
            unsigned int replacement = 32U + rand_r(seed) % 94U;
            if (replacement >= original) {
                ++replacement;
            }
            text[i] = (char)replacement;
        }
    }
}

static void *forward_worker(void *opaque)
{
    struct worker_args *args = opaque;
    for (;;) {
        struct k22_message message;
        if (k22_mailbox_receive(args->semid, args->shared, args->input, &message) == -1) {
            if (is_shutting_down(args->shared)) {
                return NULL;
            }
            perror("mailbox receive");
            begin_shutdown(args);
            return NULL;
        }
        if (is_shutting_down(args->shared)) {
            return NULL;
        }

        if (args->channel_worker) {
            if (message.type == K22_DATA) {
                corrupt_text(message.payload, message.payload_len,
                             args->shared->corruption_probability,
                             &args->random_seed);
                corrupt_text(message.checksum, message.checksum_len,
                             args->shared->corruption_probability,
                             &args->random_seed);
            }
        } else if (message.type == K22_DATA) {
            make_checksum(&message);
        }

        if (k22_mailbox_send(args->semid, args->shared, args->output, &message) == -1) {
            if (is_shutting_down(args->shared)) {
                return NULL;
            }
            perror("mailbox send");
            begin_shutdown(args);
            return NULL;
        }

    }
}

static void *encoder_inbound_worker(void *opaque)
{
    struct worker_args *args = opaque;
    for (;;) {
        struct k22_message message;
        if (k22_mailbox_receive(args->semid, args->shared, args->input, &message) == -1) {
            if (is_shutting_down(args->shared)) {
                return NULL;
            }
            perror("encoder mailbox receive");
            begin_shutdown(args);
            return NULL;
        }
        if (is_shutting_down(args->shared)) {
            return NULL;
        }

        if (message.type == K22_TERM) {
            if (k22_mailbox_send(args->semid, args->shared, args->output, &message) == -1 &&
                !is_shutting_down(args->shared)) {
                perror("encoder TERM forward");
            }
            begin_shutdown(args);
            return NULL;
        }

        if (message.type == K22_DATA) {
            struct k22_message reply;
            memset(&reply, 0, sizeof(reply));
            reply.type = checksum_matches(&message) ? K22_ACK : K22_NACK;
            reply.sequence = message.sequence;
            if (reply.type == K22_ACK) {
                message.checksum_len = 0;
                message.checksum[0] = '\0';
                if (k22_mailbox_send(args->semid, args->shared,
                                     args->output, &message) == -1) {
                    if (is_shutting_down(args->shared)) {
                        return NULL;
                    }
                    perror("encoder delivery");
                    begin_shutdown(args);
                    return NULL;
                }
            }
            enum k22_mailbox_id reply_output =
                (args->output == K22_ENC1_TO_P1) ? K22_ENC1_TO_CHAN : K22_ENC2_TO_CHAN;
            if (k22_mailbox_send(args->semid, args->shared,
                                 reply_output, &reply) == -1) {
                if (is_shutting_down(args->shared)) {
                    return NULL;
                }
                perror("encoder ACK/NACK");
                begin_shutdown(args);
                return NULL;
            }
            continue;
        }

        if (k22_mailbox_send(args->semid, args->shared, args->output, &message) == -1) {
            if (is_shutting_down(args->shared)) {
                return NULL;
            }
            perror("encoder control forward");
            begin_shutdown(args);
            return NULL;
        }
    }
}

int k22_run_encoder(int side, int semid, struct k22_shared *shared)
{
    if ((side != 1 && side != 2) || shared == NULL) {
        errno = EINVAL;
        return -1;
    }

    struct worker_args outgoing;
    struct worker_args incoming;
    if (side == 1) {
        outgoing = (struct worker_args){ semid, shared, K22_P1_TO_ENC1,
                                         K22_ENC1_TO_CHAN, 0,
                                         (unsigned int)getpid() };
        incoming = (struct worker_args){ semid, shared, K22_CHAN_TO_ENC1,
                                         K22_ENC1_TO_P1, 0,
                                         (unsigned int)getpid() ^ 0x51U };
    } else {
        outgoing = (struct worker_args){ semid, shared, K22_P2_TO_ENC2,
                                         K22_ENC2_TO_CHAN, 0,
                                         (unsigned int)getpid() };
        incoming = (struct worker_args){ semid, shared, K22_CHAN_TO_ENC2,
                                         K22_ENC2_TO_P2, 0,
                                         (unsigned int)getpid() ^ 0xa2U };
    }

    pthread_t out_thread;
    pthread_t in_thread;
    int error = pthread_create(&out_thread, NULL, forward_worker, &outgoing);
    if (error != 0) {
        errno = error;
        return -1;
    }
    error = pthread_create(&in_thread, NULL, encoder_inbound_worker, &incoming);
    if (error != 0) {
        errno = error;
        begin_shutdown(&outgoing);
        (void)pthread_join(out_thread, NULL);
        return -1;
    }
    (void)pthread_join(out_thread, NULL);
    (void)pthread_join(in_thread, NULL);
    return 0;
}

int k22_run_channel(int semid, struct k22_shared *shared)
{
    if (shared == NULL) {
        errno = EINVAL;
        return -1;
    }
    struct worker_args p1_to_p2 = { semid, shared, K22_ENC1_TO_CHAN,
                                    K22_CHAN_TO_ENC2, 1,
                                    (unsigned int)getpid() ^ 0x11U };
    struct worker_args p2_to_p1 = { semid, shared, K22_ENC2_TO_CHAN,
                                    K22_CHAN_TO_ENC1, 1,
                                    (unsigned int)getpid() ^ 0x22U };
    pthread_t forward_thread;
    pthread_t reverse_thread;
    int error = pthread_create(&forward_thread, NULL, forward_worker, &p1_to_p2);
    if (error != 0) {
        errno = error;
        return -1;
    }
    error = pthread_create(&reverse_thread, NULL, forward_worker, &p2_to_p1);
    if (error != 0) {
        errno = error;
        begin_shutdown(&p1_to_p2);
        (void)pthread_join(forward_thread, NULL);
        return -1;
    }
    (void)pthread_join(forward_thread, NULL);
    (void)pthread_join(reverse_thread, NULL);
    return 0;
}
