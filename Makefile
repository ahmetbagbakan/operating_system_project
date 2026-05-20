CC=gcc
CFLAGS=-Wall -Wextra -O2 -pthread
LDFLAGS=-lrt

all: procx

procx: procx.c
	$(CC) $(CFLAGS) -o procx procx.c $(LDFLAGS)

clean:
	rm -f procx

