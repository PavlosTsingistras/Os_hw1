#ifndef K22_SERVICES_H
#define K22_SERVICES_H

#include "ipc.h"

int k22_run_encoder(int side, int semid, struct k22_shared *shared);
int k22_run_channel(int semid, struct k22_shared *shared);

#endif
