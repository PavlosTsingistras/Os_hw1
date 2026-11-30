#ifndef K22_IPC_UTIL_H
#define K22_IPC_UTIL_H

#include "ipc.h"

int k22_open_existing(int *shmid_out, int *semid_out,
                      struct k22_shared **shared_out);
int k22_sem_change(int semid, unsigned short sem_num, short delta);
int k22_set_initial_semaphores(int semid);
void k22_remove_ipc(int shmid, int semid);
int k22_mailbox_send(int semid, struct k22_shared *shared,
                     enum k22_mailbox_id mailbox,
                     const struct k22_message *message);
int k22_mailbox_receive(int semid, struct k22_shared *shared,
                        enum k22_mailbox_id mailbox,
                        struct k22_message *message);

#endif
