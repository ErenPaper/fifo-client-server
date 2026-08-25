/*
 * pipebus — wire protocol shared by broker and client.
 *
 * Everything travels as newline-terminated ASCII lines. Two rules keep the
 * framing honest across a shared FIFO:
 *
 *   1. Every line is kept under PIPE_BUF, so a single write() is atomic and
 *      concurrent clients writing to the one registry FIFO never interleave.
 *   2. A line never contains an embedded newline; the newline *is* the frame
 *      delimiter. Readers accumulate bytes and split on '\n'.
 *
 * Client -> broker (all sent to the well-known registry FIFO). Every line is
 * prefixed with the sender's numeric id so the broker knows who is talking:
 *
 *     <id> HELLO <inbox-path>     register; broker opens <inbox-path> to reach you
 *     <id> SUB   <topic>          start receiving messages on <topic> (or "*")
 *     <id> UNSUB <topic>          stop receiving <topic>
 *     <id> PUB   <topic> <text>   publish <text> to every subscriber of <topic>
 *     <id> PING                   liveness check; broker replies INFO pong
 *     <id> BYE                    unregister and drop all subscriptions
 *
 * Broker -> client (sent to that client's private inbox FIFO):
 *
 *     MSG  <topic> <from> <text>  a published message you're subscribed to
 *     INFO <text>                 acks, pongs, and human-readable notices
 */
#ifndef PIPEBUS_PROTOCOL_H
#define PIPEBUS_PROTOCOL_H

#include <limits.h>

/* Directory that holds the registry FIFO and every per-client inbox FIFO. */
#define PB_DIR       "/tmp/pipebus"
#define PB_REGISTRY  PB_DIR "/registry"

/* A single protocol line, delimiter included, must fit in one atomic write. */
#ifndef PIPE_BUF
#define PIPE_BUF 512
#endif
#define PB_LINE_MAX  PIPE_BUF

#define PB_TOPIC_MAX 64          /* longest topic name                        */
#define PB_WILDCARD  "*"         /* subscribe to this to receive every topic  */

#endif /* PIPEBUS_PROTOCOL_H */
