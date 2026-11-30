#define _POSIX_C_SOURCE 200809L
#include "ipc_util.h"

#include <errno.h>
#include <pthread.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/shm.h>

struct process_context {
    int process_number;
    int semid;
    struct k22_shared *shared;
    enum k22_mailbox_id incoming;
    enum k22_mailbox_id outgoing;
    pthread_mutex_t lock;
    pthread_cond_t reply_changed;
    uint64_t next_sequence;
    uint64_t waiting_sequence;
    uint32_t reply_type;
    int waiting_for_reply;
    int reply_ready;
    int input_failed;
    int term_sent;
    pthread_t input_thread;
};

static void usage(const char *program)
{
    fprintf(stderr, "Usage: %s {1|2}\n", program);
}

static void wake_all_mailboxes(int semid)
{
    for (int i = 0; i < K22_MAILBOX_COUNT; ++i) {
        (void)k22_sem_change(semid,
                             (unsigned short)k22_empty_sem((enum k22_mailbox_id)i), 1);
        (void)k22_sem_change(semid,
                             (unsigned short)k22_full_sem((enum k22_mailbox_id)i), 1);
    }
}

static int is_shutting_down(struct k22_shared *shared)
{
    return __atomic_load_n(&shared->shutting_down, __ATOMIC_ACQUIRE);
}

static void begin_shutdown(struct process_context *context)
{
    int was_shutting_down = __atomic_exchange_n(&context->shared->shutting_down, 1,
                                                 __ATOMIC_ACQ_REL);
    if (!was_shutting_down) {
        wake_all_mailboxes(context->semid);
    }
    pthread_mutex_lock(&context->lock);
    pthread_cond_broadcast(&context->reply_changed);
    pthread_mutex_unlock(&context->lock);
}

static int send_term(struct process_context *context)
{
    if (__atomic_exchange_n(&context->term_sent, 1, __ATOMIC_ACQ_REL)) {
        return 0;
    }
    struct k22_message term;
    memset(&term, 0, sizeof(term));
    term.type = K22_TERM;
    if (k22_mailbox_send(context->semid, context->shared,
                         context->outgoing, &term) == -1) {
        if (!is_shutting_down(context->shared)) {
            perror("send TERM");
            return -1;
        }
    }
    return 0;
}

static void *input_worker(void *opaque)
{
    struct process_context *context = opaque;
    char *line = NULL;
    size_t capacity = 0;
    int terminate_after_input = 0;

    while (!is_shutting_down(context->shared)) {
        ssize_t length = getline(&line, &capacity, stdin);
        if (length == -1) {
            if (errno == EINTR) {
                clearerr(stdin);
                continue;
            }
            if (!feof(stdin)) {
                perror("getline");
                context->input_failed = 1;
            }
            terminate_after_input = 1;
            break;
        }

        if (length > 0 && line[length - 1] == '\n') {
            --length;
        }
        if (length == 4 && memcmp(line, "TERM", 4) == 0) {
            terminate_after_input = 1;
            break;
        }
        if (length > K22_MAX_TEXT) {
            fprintf(stderr, "Message is too long (maximum %d bytes).\n", K22_MAX_TEXT);
            continue;
        }
        if (memchr(line, '\0', (size_t)length) != NULL) {
            fprintf(stderr, "Messages cannot contain NUL bytes.\n");
            continue;
        }

        struct k22_message message;
        memset(&message, 0, sizeof(message));
        message.type = K22_DATA;
        message.payload_len = (uint32_t)length;
        message.sequence = ++context->next_sequence;
        memcpy(message.payload, line, (size_t)length);
        message.payload[length] = '\0';

        int delivered = 0;
        for (unsigned int attempt = 1;
             attempt <= (unsigned int)context->shared->max_attempts; ++attempt) {
            pthread_mutex_lock(&context->lock);
            context->waiting_sequence = message.sequence;
            context->waiting_for_reply = 1;
            context->reply_ready = 0;
            pthread_mutex_unlock(&context->lock);

            if (k22_mailbox_send(context->semid, context->shared,
                                 context->outgoing, &message) == -1) {
                if (!is_shutting_down(context->shared)) {
                    perror("send message");
                    context->input_failed = 1;
                }
                break;
            }

            pthread_mutex_lock(&context->lock);
            while (!context->reply_ready && !is_shutting_down(context->shared)) {
                pthread_cond_wait(&context->reply_changed, &context->lock);
            }
            uint32_t reply = context->reply_type;
            context->reply_ready = 0;
            pthread_mutex_unlock(&context->lock);

            if (is_shutting_down(context->shared)) {
                break;
            }
            if (reply == K22_ACK) {
                printf("[P%d] delivered: %.*s\n", context->process_number,
                       (int)message.payload_len, message.payload);
                fflush(stdout);
                delivered = 1;
                break;
            }
            if (reply == K22_NACK &&
                attempt < (unsigned int)context->shared->max_attempts) {
                fprintf(stderr, "[P%d] message corrupted; retrying (%u/%d).\n",
                        context->process_number, attempt + 1,
                        context->shared->max_attempts);
                continue;
            }
            if (reply == K22_NACK) {
                break;
            }
        }
        pthread_mutex_lock(&context->lock);
        context->waiting_for_reply = 0;
        pthread_mutex_unlock(&context->lock);
        if (!delivered && !is_shutting_down(context->shared)) {
            fprintf(stderr, "[P%d] message was not delivered.\n",
                    context->process_number);
        }
    }

    free(line);
    if (terminate_after_input && !is_shutting_down(context->shared)) {
        (void)send_term(context);
    }
    return NULL;
}

static void *receive_worker(void *opaque)
{
    struct process_context *context = opaque;
    for (;;) {
        struct k22_message message;
        if (k22_mailbox_receive(context->semid, context->shared,
                                context->incoming, &message) == -1) {
            if (is_shutting_down(context->shared)) {
                (void)pthread_cancel(context->input_thread);
                return NULL;
            }
            perror("receive message");
            begin_shutdown(context);
            (void)pthread_cancel(context->input_thread);
            return NULL;
        }

        if (message.type == K22_TERM) {
            printf("[P%d] received TERM; shutting down.\n", context->process_number);
            fflush(stdout);
            begin_shutdown(context);
            (void)pthread_cancel(context->input_thread);
            return NULL;
        }
        if (is_shutting_down(context->shared)) {
            (void)pthread_cancel(context->input_thread);
            return NULL;
        }
        if (message.type == K22_DATA) {
            printf("[P%d] received from P%d: %.*s\n", context->process_number,
                   3 - context->process_number, (int)message.payload_len,
                   message.payload);
            fflush(stdout);
            continue;
        }
        if (message.type == K22_ACK || message.type == K22_NACK) {
            pthread_mutex_lock(&context->lock);
            if (context->waiting_for_reply &&
                context->waiting_sequence == message.sequence) {
                context->reply_type = message.type;
                context->reply_ready = 1;
                pthread_cond_signal(&context->reply_changed);
            }
            pthread_mutex_unlock(&context->lock);
        }
    }
}

int main(int argc, char **argv)
{
    if (argc != 2 || (strcmp(argv[1], "1") != 0 && strcmp(argv[1], "2") != 0)) {
        usage(argv[0]);
        return EXIT_FAILURE;
    }

    struct process_context context;
    memset(&context, 0, sizeof(context));
    context.process_number = argv[1][0] - '0';
    if (context.process_number == 1) {
        context.incoming = K22_ENC1_TO_P1;
        context.outgoing = K22_P1_TO_ENC1;
    } else {
        context.incoming = K22_ENC2_TO_P2;
        context.outgoing = K22_P2_TO_ENC2;
    }

    int shmid = -1;
    if (k22_open_existing(&shmid, &context.semid, &context.shared) == -1) {
        perror("IPC attach");
        fprintf(stderr, "Start the system with ./start -p <probability> -n <attempts> first.\n");
        return EXIT_FAILURE;
    }
    if (pthread_mutex_init(&context.lock, NULL) != 0 ||
        pthread_cond_init(&context.reply_changed, NULL) != 0) {
        fprintf(stderr, "Could not initialize process synchronization.\n");
        (void)shmdt(context.shared);
        return EXIT_FAILURE;
    }

    printf("P%d attached (p=%.6g, n=%d). Enter a message or TERM.\n",
           context.process_number, context.shared->corruption_probability,
           context.shared->max_attempts);
    fflush(stdout);

    pthread_t receiver;
    int error = pthread_create(&context.input_thread, NULL, input_worker, &context);
    if (error != 0) {
        errno = error;
        perror("pthread_create input");
        begin_shutdown(&context);
        (void)shmdt(context.shared);
        return EXIT_FAILURE;
    }
    error = pthread_create(&receiver, NULL, receive_worker, &context);
    if (error != 0) {
        errno = error;
        perror("pthread_create receiver");
        begin_shutdown(&context);
        (void)pthread_cancel(context.input_thread);
        (void)pthread_join(context.input_thread, NULL);
        (void)shmdt(context.shared);
        return EXIT_FAILURE;
    }

    (void)pthread_join(context.input_thread, NULL);
    if (!is_shutting_down(context.shared)) {
        (void)send_term(&context);
    }
    (void)pthread_join(receiver, NULL);
    int result = context.input_failed ? EXIT_FAILURE : EXIT_SUCCESS;

    (void)pthread_cond_destroy(&context.reply_changed);
    (void)pthread_mutex_destroy(&context.lock);
    (void)shmdt(context.shared);
    (void)shmid;
    return result;
}
