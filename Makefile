CC      = gcc
CFLAGS  = -Wall -Wextra -O2 -pthread
TARGETS = server client

.PHONY: all clean

all: $(TARGETS)

server: server.c
	$(CC) $(CFLAGS) -o server server.c

client: client.c
	$(CC) $(CFLAGS) -o client client.c

clean:
	rm -f $(TARGETS) /tmp/job_*.elf /tmp/remote_job_*.elf /tmp/client_job.elf
