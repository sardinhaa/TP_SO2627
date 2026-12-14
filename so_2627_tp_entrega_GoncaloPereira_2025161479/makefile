CC     = gcc
CFLAGS = -Wall -Wextra -g -pthread

all: central estafeta gerador

central: central.c core.c console.c common.h central.h core.h console.h
	$(CC) $(CFLAGS) -o $@ central.c core.c console.c

estafeta: estafeta.c common.h
	$(CC) $(CFLAGS) -o $@ estafeta.c

gerador: gerador.c common.h
	$(CC) $(CFLAGS) -o $@ gerador.c

clean:
	rm -f central estafeta gerador *.o
