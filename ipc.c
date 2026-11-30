#define _POSIX_C_SOURCE 200809L
#include "ipc.h"

#include <errno.h>
#include <stdio.h>
#include <string.h>
#include <sys/ipc.h>
#include <sys/sem.h>
#include <sys/shm.h>

static int valid_message(const struct k22_message *message)
{
    if (message == NULL || message->type < K22_DATA ||
        message->type > K22_TERM) {
        errno = EPROTO;
        return 0;
    }

    if (message->type == K22_DATA) {
        if (message->payload_len > K22_MAX_TEXT ||
            message->checksum_len > 16 ||
            message->payload[message->payload_len] != '\0' ||
            message->checksum[message->checksum_len] != '\0') {
            errno = EMSGSIZE;
            return 0;
        }
    } else if (message->payload_len != 0 || message->checksum_len != 0) {
        errno = EPROTO;
        return 0;
    }
    return 1;
}

union k22_semun {
    int val;
    struct semid_ds *buf;
    unsigned short *array;
};

int k22_open_existing(int *shmid_out, int *semid_out,
                      struct k22_shared **shared_out)
{
    int shmid = shmget(K22_SHM_KEY, sizeof(struct k22_shared), 0600);
    if (shmid == -1) {
        return -1;
    }

    int semid = semget(K22_SEM_KEY, K22_SEM_COUNT, 0600);
    if (semid == -1) {
        return -1;
    }

    void *address = shmat(shmid, NULL, 0);
    if (address == (void *)-1) {
        return -1;
    }

    struct k22_shared *shared = address;
    if (shared->magic != K22_MAGIC || shared->version != K22_VERSION ||
        !shared->initialized) {
        (void)shmdt(shared);
        errno = EPROTO;
        return -1;
    }

    *shmid_out = shmid;
    *semid_out = semid;
    *shared_out = shared;
    return 0;
}

int k22_sem_change(int semid, unsigned short sem_num, short delta)
{
    struct sembuf operation = {
        .sem_num = sem_num,
        .sem_op = delta,
        .sem_flg = 0
    };

    while (semop(semid, &operation, 1) == -1) {
        if (errno != EINTR) {
            return -1;
        }
    }
    return 0;
}

int k22_set_initial_semaphores(int semid)
{
    unsigned short values[K22_SEM_COUNT];
    for (unsigned i = 0; i < K22_MAILBOX_COUNT; ++i) {
        values[k22_empty_sem((enum k22_mailbox_id)i)] = 1;
        values[k22_full_sem((enum k22_mailbox_id)i)] = 0;
    }
    union k22_semun argument;
    argument.array = values;
    return semctl(semid, 0, SETALL, argument);
}

int k22_mailbox_send(int semid, struct k22_shared *shared,
                     enum k22_mailbox_id mailbox,
                     const struct k22_message *message)
{
    if (shared == NULL || mailbox < 0 || mailbox >= K22_MAILBOX_COUNT) {
        errno = EINVAL;
        return -1;
    }
    if (!valid_message(message)) {
        return -1;
    }
    if (k22_sem_change(semid, (unsigned short)k22_empty_sem(mailbox), -1) == -1) {
        return -1;
    }

    if (__atomic_load_n(&shared->shutting_down, __ATOMIC_ACQUIRE)) {
        (void)k22_sem_change(semid, (unsigned short)k22_empty_sem(mailbox), 1);
        errno = ECANCELED;
        return -1;
    }

    shared->mailboxes[mailbox].message = *message;
    if (k22_sem_change(semid, (unsigned short)k22_full_sem(mailbox), 1) == -1) {
        int saved_errno = errno;
        (void)k22_sem_change(semid, (unsigned short)k22_empty_sem(mailbox), 1);
        errno = saved_errno;
        return -1;
    }
    return 0;
}

int k22_mailbox_receive(int semid, struct k22_shared *shared,
                        enum k22_mailbox_id mailbox,
                        struct k22_message *message)
{
    if (shared == NULL || message == NULL || mailbox < 0 ||
        mailbox >= K22_MAILBOX_COUNT) {
        errno = EINVAL;
        return -1;
    }
    if (k22_sem_change(semid, (unsigned short)k22_full_sem(mailbox), -1) == -1) {
        return -1;
    }

    *message = shared->mailboxes[mailbox].message;
    if (k22_sem_change(semid, (unsigned short)k22_empty_sem(mailbox), 1) == -1) {
        return -1;
    }
    if (!valid_message(message)) {
        return -1;
    }
    return 0;
}

void k22_remove_ipc(int shmid, int semid)
{
    if (semid >= 0) {
        (void)semctl(semid, 0, IPC_RMID);
    }
    if (shmid >= 0) {
        (void)shmctl(shmid, IPC_RMID, NULL);
    }
}
