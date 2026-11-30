#define _POSIX_C_SOURCE 200809L
#include "ipc_util.h"
#include "services.h"

#include <errno.h>
#include <getopt.h>
#include <math.h>
#include <signal.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/sem.h>
#include <sys/shm.h>
#include <sys/wait.h>
#include <unistd.h>

static volatile sig_atomic_t stop_requested;

static void request_stop(int signal_number)
{
    (void)signal_number;
    stop_requested = 1;
}

static void usage(const char *program)
{
    fprintf(stderr, "Usage: %s -p <probability 0..1> -n <attempts>\n", program);
}

static int parse_probability(const char *text, double *result)
{
    char *end = NULL;
    errno = 0;
    double value = strtod(text, &end);
    if (errno != 0 || end == text || *end != '\0' || !isfinite(value) ||
        value < 0.0 || value > 1.0) {
        return -1;
    }
    *result = value;
    return 0;
}

static int parse_attempts(const char *text, int *result)
{
    char *end = NULL;
    errno = 0;
    long value = strtol(text, &end, 10);
    if (errno != 0 || end == text || *end != '\0' || value < 1 ||
        value > INT_MAX) {
        return -1;
    }
    *result = (int)value;
    return 0;
}

static void wake_services(int semid)
{
    for (int i = 0; i < K22_MAILBOX_COUNT; ++i) {
        (void)k22_sem_change(semid, (unsigned short)k22_empty_sem((enum k22_mailbox_id)i), 1);
        (void)k22_sem_change(semid, (unsigned short)k22_full_sem((enum k22_mailbox_id)i), 1);
    }
}

int main(int argc, char **argv)
{
    double probability = -1.0;
    int attempts = 0;
    int have_p = 0;
    int have_n = 0;
    int option;

    opterr = 0;
    while ((option = getopt(argc, argv, "p:n:")) != -1) {
        switch (option) {
        case 'p':
            if (have_p || parse_probability(optarg, &probability) == -1) {
                usage(argv[0]);
                return EXIT_FAILURE;
            }
            have_p = 1;
            break;
        case 'n':
            if (have_n || parse_attempts(optarg, &attempts) == -1) {
                usage(argv[0]);
                return EXIT_FAILURE;
            }
            have_n = 1;
            break;
        default:
            usage(argv[0]);
            return EXIT_FAILURE;
        }
    }
    if (!have_p || !have_n || optind != argc) {
        usage(argv[0]);
        return EXIT_FAILURE;
    }

    int shmid = shmget(K22_SHM_KEY, sizeof(struct k22_shared),
                       IPC_CREAT | IPC_EXCL | 0600);
    if (shmid == -1) {
        perror("shmget");
        fprintf(stderr, "Could not create IPC shared memory (an earlier run may still exist).\n");
        return EXIT_FAILURE;
    }

    int semid = semget(K22_SEM_KEY, K22_SEM_COUNT,
                       IPC_CREAT | IPC_EXCL | 0600);
    if (semid == -1) {
        perror("semget");
        (void)shmctl(shmid, IPC_RMID, NULL);
        return EXIT_FAILURE;
    }

    struct k22_shared *shared = shmat(shmid, NULL, 0);
    if (shared == (void *)-1) {
        perror("shmat");
        k22_remove_ipc(shmid, semid);
        return EXIT_FAILURE;
    }

    memset(shared, 0, sizeof(*shared));
    shared->magic = K22_MAGIC;
    shared->version = K22_VERSION;
    shared->manager_pid = getpid();
    shared->corruption_probability = probability;
    shared->max_attempts = attempts;

    if (k22_set_initial_semaphores(semid) == -1) {
        perror("semctl SETALL");
        (void)shmdt(shared);
        k22_remove_ipc(shmid, semid);
        return EXIT_FAILURE;
    }

    pid_t children[K22_CHILDREN];
    int child_count = 0;
    for (; child_count < K22_CHILDREN; ++child_count) {
        pid_t pid = fork();
        if (pid == -1) {
            perror("fork");
            break;
        }
        if (pid == 0) {
            int result;
            if (child_count == 0) {
                result = k22_run_encoder(1, semid, shared);
            } else if (child_count == 1) {
                result = k22_run_encoder(2, semid, shared);
            } else {
                result = k22_run_channel(semid, shared);
            }
            (void)shmdt(shared);
            _exit(result == 0 ? EXIT_SUCCESS : EXIT_FAILURE);
        }
        children[child_count] = pid;
    }

    if (child_count != K22_CHILDREN) {
        __atomic_store_n(&shared->shutting_down, 1, __ATOMIC_RELEASE);
        wake_services(semid);
        for (int i = 0; i < child_count; ++i) {
            (void)waitpid(children[i], NULL, 0);
        }
        (void)shmdt(shared);
        k22_remove_ipc(shmid, semid);
        return EXIT_FAILURE;
    }

    shared->initialized = 1;
    printf("IPC ready: p=%.6g, n=%d. Run ./proc 1 and ./proc 2 in separate terminals.\n",
           probability, attempts);
    fflush(stdout);

    struct sigaction action;
    memset(&action, 0, sizeof(action));
    action.sa_handler = request_stop;
    sigemptyset(&action.sa_mask);
    (void)sigaction(SIGINT, &action, NULL);
    (void)sigaction(SIGTERM, &action, NULL);

    int reaped = 0;
    int shutdown_started = 0;
    while (reaped < child_count) {
        int status;
        pid_t ended = waitpid(-1, &status, 0);
        if (ended == -1) {
            if (errno == EINTR) {
                if (stop_requested && !shutdown_started) {
                    __atomic_store_n(&shared->shutting_down, 1, __ATOMIC_RELEASE);
                    wake_services(semid);
                    shutdown_started = 1;
                }
                continue;
            }
            perror("waitpid");
            break;
        }
        ++reaped;
        if (!shutdown_started) {
            __atomic_store_n(&shared->shutting_down, 1, __ATOMIC_RELEASE);
            wake_services(semid);
            shutdown_started = 1;
        }
        (void)status;
    }

    (void)shmdt(shared);
    k22_remove_ipc(shmid, semid);
    return (reaped == child_count) ? EXIT_SUCCESS : EXIT_FAILURE;
}
