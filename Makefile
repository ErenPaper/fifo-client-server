# pipebus — publish/subscribe message broker over named pipes
CC      := cc
CFLAGS  := -std=c11 -Wall -Wextra -O2
BINS    := pipebus-broker pipebus-client

.PHONY: all clean demo

all: $(BINS)

pipebus-broker: broker.c protocol.h
	$(CC) $(CFLAGS) -o $@ broker.c

pipebus-client: client.c protocol.h
	$(CC) $(CFLAGS) -o $@ client.c

# Quick smoke test: start a broker, subscribe a listener, publish to it, tear down.
demo: all
	@./scripts/demo.sh

clean:
	rm -f $(BINS)
	rm -rf /tmp/pipebus
