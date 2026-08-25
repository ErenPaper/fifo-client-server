/*
 * pipebus client — an interactive front end to the broker.
 *
 * On start it creates its own inbox FIFO (PB_DIR/cli-<pid>), opens it for
 * reading, and HELLOs the broker with that path. From then on it poll()s two
 * things at once: your keyboard and the inbox. Whatever the broker delivers
 * prints as it arrives; whatever you type is turned into a request line and
 * written to the shared registry FIFO.
 *
 * Commands (type at the > prompt):
 *     sub <topic>            subscribe (use "*" for every topic)
 *     unsub <topic>          unsubscribe
 *     pub <topic> <text>     publish text to a topic
 *     ping                   ask the broker for a pong
 *     quit                   leave
 *
 * One-shot form for scripting / demos:
 *     ./pipebus-client --pub <topic> <text>     publish once and exit
 *
 * Build: see Makefile.  The broker must be running first.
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

static char inbox_path[256];

static void cleanup(void) { if (inbox_path[0]) unlink(inbox_path); }
static void on_signal(int sig) { (void)sig; cleanup(); _exit(0); }

/* Write one newline-framed request line to the registry FIFO. Opened per call
 * and closed immediately: the write is atomic (< PIPE_BUF) so this is safe
 * even with other clients writing concurrently. */
static int send_request(const char *line) {
    int fd = open(PB_REGISTRY, O_WRONLY);
    if (fd < 0) { fprintf(stderr, "broker not running? (%s)\n", strerror(errno)); return -1; }
    ssize_t n = write(fd, line, strlen(line));
    close(fd);
    return n < 0 ? -1 : 0;
}

/* Turn a typed command into a protocol line and send it. Returns 1 to keep
 * going, 0 to quit. */
static int handle_command(long id, char *line) {
    char *save = NULL;
    char *cmd  = strtok_r(line, " \n", &save);
    if (!cmd) return 1;

    char out[PB_LINE_MAX];
    if (strcmp(cmd, "sub") == 0 || strcmp(cmd, "unsub") == 0) {
        char *topic = strtok_r(NULL, " \n", &save);
        if (!topic) { puts("usage: sub|unsub <topic>"); return 1; }
        snprintf(out, sizeof out, "%ld %s %s\n", id, strcmp(cmd, "sub") == 0 ? "SUB" : "UNSUB", topic);
        send_request(out);
    } else if (strcmp(cmd, "pub") == 0) {
        char *topic = strtok_r(NULL, " \n", &save);
        char *text  = strtok_r(NULL, "\n",  &save);
        if (!topic || !text) { puts("usage: pub <topic> <text>"); return 1; }
        snprintf(out, sizeof out, "%ld PUB %s %s\n", id, topic, text);
        send_request(out);
    } else if (strcmp(cmd, "ping") == 0) {
        snprintf(out, sizeof out, "%ld PING\n", id);
        send_request(out);
    } else if (strcmp(cmd, "quit") == 0 || strcmp(cmd, "exit") == 0) {
        snprintf(out, sizeof out, "%ld BYE\n", id);
        send_request(out);
        return 0;
    } else {
        printf("unknown command '%s' (sub|unsub|pub|ping|quit)\n", cmd);
    }
    return 1;
}

int main(int argc, char **argv) {
    long id = (long)getpid();

    /* one-shot publish: fire and exit, no inbox needed */
    if (argc >= 4 && strcmp(argv[1], "--pub") == 0) {
        char out[PB_LINE_MAX];
        snprintf(out, sizeof out, "%ld PUB %s %s\n", id, argv[2], argv[3]);
        return send_request(out) == 0 ? 0 : 1;
    }

    struct sigaction sa = {0};
    sa.sa_handler = on_signal;
    sigaction(SIGINT,  &sa, NULL);
    sigaction(SIGTERM, &sa, NULL);

    snprintf(inbox_path, sizeof inbox_path, "%s/cli-%ld", PB_DIR, id);
    if (mkfifo(inbox_path, 0600) < 0 && errno != EEXIST) { perror("mkfifo inbox"); return 1; }

    /* O_RDWR so our own inbox never reports EOF while we hold it open */
    int inbox = open(inbox_path, O_RDWR | O_NONBLOCK);
    if (inbox < 0) { perror("open inbox"); cleanup(); return 1; }

    char hello[PB_LINE_MAX];
    snprintf(hello, sizeof hello, "%ld HELLO %s\n", id, inbox_path);
    if (send_request(hello) < 0) { cleanup(); return 1; }

    printf("connected as %ld — type: sub <t> | pub <t> <msg> | ping | quit\n> ", id);
    fflush(stdout);

    struct pollfd pfds[2] = {
        { .fd = STDIN_FILENO, .events = POLLIN },
        { .fd = inbox,        .events = POLLIN },
    };

    char buf[PB_LINE_MAX * 4];
    int running = 1;
    while (running) {
        if (poll(pfds, 2, -1) < 0) { if (errno == EINTR) continue; perror("poll"); break; }

        if (pfds[0].revents & POLLIN) {                 /* keyboard */
            char cmd[PB_LINE_MAX];
            if (!fgets(cmd, sizeof cmd, stdin)) break;   /* EOF (Ctrl-D) */
            running = handle_command(id, cmd);
            if (running) { printf("> "); fflush(stdout); }
        }

        if (pfds[1].revents & POLLIN) {                 /* broker delivery */
            ssize_t n;
            while ((n = read(inbox, buf, sizeof buf - 1)) > 0) {
                buf[n] = '\0';
                fputs(buf, stdout);                      /* lines already \n-terminated */
            }
            printf("> "); fflush(stdout);
        }
    }

    cleanup();
    return 0;
}
