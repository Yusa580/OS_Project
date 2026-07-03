CC	=	gcc
CFLAGS	=	-Wall	-Wextra	-O2

all:	server

server:	src/server.c
	$(CC)	$(CFLAGS)	src/server.c	-o	server
clean:
	rm	-f	server