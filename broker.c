/*
 * pipebus broker — a publish/subscribe message router built on named pipes.
 *
 * Design in one breath: clients all write requests to one well-known FIFO
 * (PB_REGISTRY); the broker multiplexes it with poll() and, for each PUB,
 * fans the message out to every subscriber by writing to that subscriber's
 * own private inbox FIFO. Requests are newline-framed and kept under PIPE_BUF
 * so many clients sharing the registry never interleave a write.
 *
 * The registry is opened O_RDWR: a FIFO with no writers reports EOF, and by
 * holding a write end ourselves we keep the read end alive across the gaps
 * when zero clients are connected.
 *
 * Build: see Makefile.  Run: ./pipebus-broker   (Ctrl-C to stop)
 */
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <errno.h>
#include <fcntl.h>
#include <poll.h>
#include <signal.h>
#include <unistd.h>
#include <sys/stat.h>
#include <sys/types.h>

#include "protocol.h"

#define MAX_CLIENTS 64
#define MAX_TOPICS  16

typedef struct {
    int  used;
    long id;                              /* client-chosen id (its pid)      */
    int  fd;                              /* write end of client inbox FIFO  */
    char topics[MAX_TOPICS][PB_TOPIC_MAX];
    int  ntopics;
} client_t;

static client_t clients[MAX_CLIENTS];
static volatile sig_atomic_t stop_requested = 0;

static void on_signal(int sig) { (void)sig; stop_requested = 1; }

/* ---- client table ---------------------------------------------------- */

static int find_client(long id) {
    for (int i = 0; i < MAX_CLIENTS; i++)
        if (clients[i].used && clients[i].id == id) return i;
    return -1;
}

static void drop_client(int i) {
    if (!clients[i].used) return;
    close(clients[i].fd);
    fprintf(stderr, "[broker] client %ld left\n", clients[i].id);
    memset(&clients[i], 0, sizeof clients[i]);
}

/* Send one already-newline-terminated line to a client's inbox. A dead or
 * wedged reader gets the client dropped rather than stalling the broker. */
static void send_line(int i, const char *line) {
    ssize_t n = write(clients[i].fd, line, strlen(line));
    if (n < 0 && (errno == EPIPE || errno == EAGAIN))
        drop_client(i);
}

static void add_client(long id, const char *inbox) {
    if (find_client(id) >= 0) return;            /* already registered      */
    int slot = -1;
    for (int i = 0; i < MAX_CLIENTS; i++) if (!clients[i].used) { slot = i; break; }
    if (slot < 0) { fprintf(stderr, "[broker] full, refusing %ld\n", id); return; }

    int fd = open(inbox, O_WRONLY | O_NONBLOCK);
    if (fd < 0) { fprintf(stderr, "[broker] cannot open inbox %s: %s\n", inbox, strerror(errno)); return; }

    clients[slot].used = 1;
    clients[slot].id   = id;
    clients[slot].fd   = fd;
    clients[slot].ntopics = 0;
    fprintf(stderr, "[broker] client %ld joined (%s)\n", id, inbox);
    send_line(slot, "INFO welcome to pipebus\n");
}

/* ---- subscriptions --------------------------------------------------- */

static int subscribed(int i, const char *topic) {
    for (int t = 0; t < clients[i].ntopics; t++)
        if (strcmp(clients[i].topics[t], topic) == 0) return 1;
    return 0;
}

static void subscribe(int i, const char *topic) {
    if (subscribed(i, topic)) return;
    if (clients[i].ntopics >= MAX_TOPICS) { send_line(i, "INFO subscription limit reached\n"); return; }
    snprintf(clients[i].topics[clients[i].ntopics++], PB_TOPIC_MAX, "%s", topic);
    char ack[PB_LINE_MAX];
    snprintf(ack, sizeof ack, "INFO subscribed %s\n", topic);
    send_line(i, ack);
}

static void unsubscribe(int i, const char *topic) {
    for (int t = 0; t < clients[i].ntopics; t++) {
        if (strcmp(clients[i].topics[t], topic) == 0) {
            /* compact by moving the last topic into the freed slot */
            memmove(clients[i].topics[t], clients[i].topics[clients[i].ntopics - 1], PB_TOPIC_MAX);
            clients[i].ntopics--;
            char ack[PB_LINE_MAX];
            snprintf(ack, sizeof ack, "INFO unsubscribed %s\n", topic);
            send_line(i, ack);
            return;
        }
    }
}

/* Fan a published message out to every matching subscriber. */
static void publish(long from, const char *topic, const char *text) {
    char msg[PB_LINE_MAX];
    int n = snprintf(msg, sizeof msg, "MSG %s %ld %s\n", topic, from, text);
    if (n >= (int)sizeof msg) return;            /* over PIPE_BUF: drop      */
    int delivered = 0;
    for (int i = 0; i < MAX_CLIENTS; i++) {
        if (!clients[i].used) continue;
        if (subscribed(i, topic) || subscribed(i, PB_WILDCARD)) {
            send_line(i, msg);
            delivered++;
        }
    }
    fprintf(stderr, "[broker] pub %s from %ld -> %d subscriber(s)\n", topic, from, delivered);
}

/* ---- request parsing ------------------------------------------------- */

static void handle_line(char *line) {
    char *save = NULL;
    char *ids  = strtok_r(line, " ", &save);
    char *verb = strtok_r(NULL, " ", &save);
    if (!ids || !verb) return;
    long id = strtol(ids, NULL, 10);
    if (id <= 0) return;

    if (strcmp(verb, "HELLO") == 0) {
        char *inbox = strtok_r(NULL, " ", &save);
        if (inbox) add_client(id, inbox);
        return;
    }

    /* Publishing needs no inbox: a producer can fire and forget without ever
     * registering, so PUB is handled before the "must be registered" gate. */
    if (strcmp(verb, "PUB") == 0) {
        char *topic = strtok_r(NULL, " ", &save);
        char *text  = strtok_r(NULL, "",  &save); /* rest of the line        */
        if (topic && text) publish(id, topic, text);
        return;
    }

    int i = find_client(id);
    if (i < 0) return;                           /* SUB/UNSUB/PING/BYE need a client */

    if (strcmp(verb, "SUB") == 0) {
        char *topic = strtok_r(NULL, " ", &save);
        if (topic) subscribe(i, topic);
    } else if (strcmp(verb, "UNSUB") == 0) {
        char *topic = strtok_r(NULL, " ", &save);
        if (topic) unsubscribe(i, topic);
    } else if (strcmp(verb, "PING") == 0) {
        send_line(i, "INFO pong\n");
    } else if (strcmp(verb, "BYE") == 0) {
        drop_client(i);
    }
}

/* Pull whatever is readable from the registry and process complete lines. */
static void drain_registry(int fd) {
    static char buf[PB_LINE_MAX * 4];
    static size_t len = 0;

    ssize_t n;
    while ((n = read(fd, buf + len, sizeof buf - len - 1)) > 0) {
        len += (size_t)n;
        char *start = buf, *nl;
        while ((nl = memchr(start, '\n', buf + len - start)) != NULL) {
            *nl = '\0';
            handle_line(start);
            start = nl + 1;
        }
        len = buf + len - start;                 /* keep the partial tail    */
        memmove(buf, start, len);
        if (len == sizeof buf - 1) len = 0;      /* oversized garbage: reset */
    }
}

/* ---- lifecycle ------------------------------------------------------- */

static void cleanup(void) {
    for (int i = 0; i < MAX_CLIENTS; i++) drop_client(i);
    unlink(PB_REGISTRY);
    rmdir(PB_DIR);
}

int main(void) {
    signal(SIGPIPE, SIG_IGN);                    /* dead reader -> EPIPE     */
    struct sigaction sa = {0};
    sa.sa_handler = on_signal;
    sigaction(SIGINT,  &sa, NULL);
    sigaction(SIGTERM, &sa, NULL);

    if (mkdir(PB_DIR, 0700) < 0 && errno != EEXIST) { perror("mkdir"); return 1; }
    if (mkfifo(PB_REGISTRY, 0600) < 0 && errno != EEXIST) { perror("mkfifo"); return 1; }

    int reg = open(PB_REGISTRY, O_RDWR | O_NONBLOCK);
    if (reg < 0) { perror("open registry"); return 1; }

    fprintf(stderr, "[broker] listening on %s (Ctrl-C to stop)\n", PB_REGISTRY);

    struct pollfd pfd = { .fd = reg, .events = POLLIN };
    while (!stop_requested) {
        int r = poll(&pfd, 1, -1);
        if (r < 0) { if (errno == EINTR) continue; perror("poll"); break; }
        if (pfd.revents & POLLIN) drain_registry(reg);
    }

    fprintf(stderr, "\n[broker] shutting down\n");
    close(reg);
    cleanup();
    return 0;
}
