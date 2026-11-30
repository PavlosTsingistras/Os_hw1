CC ?= cc
CFLAGS ?= -std=c11 -Wall -Wextra -Wpedantic -O2
LDLIBS ?= -lm -pthread
THREAD_FLAGS ?= -pthread

COMMON_OBJECTS = ipc.o
SERVICE_OBJECTS = services.o

.PHONY: all clean

all: start proc

start: start.o $(COMMON_OBJECTS) $(SERVICE_OBJECTS)
	$(CC) $(THREAD_FLAGS) $(LDFLAGS) -o $@ $^ $(LDLIBS)

proc: proc.o $(COMMON_OBJECTS)
	$(CC) $(THREAD_FLAGS) $(LDFLAGS) -o $@ $^ $(LDLIBS)

%.o: %.c ipc.h ipc_util.h services.h
	$(CC) $(CPPFLAGS) $(CFLAGS) $(THREAD_FLAGS) -c -o $@ $<

clean:
	rm -f start proc *.o
