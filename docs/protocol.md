# Task queue wire protocol v1

The client opens a TCP connection and reads its admission response before sending any bytes. `Q1 OK READY` admits the client. If the server's pending connection queue is full, the server attempts to send `Q1 ERR BUSY` and closes. An admitted connection can carry multiple exchanges. Send one request and read its response before sending the next. Responses are ordered within the connection.

Every request and response is a line of printable ASCII bytes (`0x20` through `0x7E`) terminated by a single LF (`0x0A`). CR and CRLF are invalid. The line can contain up to **4096 bytes before LF**, in either direction. Every line starts with the version token `Q1` followed by a space. TCP read and write boundaries have no effect on framing.

In the examples, `\n` represents a single LF byte.

| Client sends | Server replies | Meaning |
| --- | --- | --- |
| `Q1 PUSH run backup\n` | `Q1 OK PUSHED\n` | Append a task to the FIFO queue. |
| `Q1 PUSH run backup\n` | `Q1 ERR FULL\n` | The queue is at capacity. The task was rejected. |
| `Q1 STATS\n` | `Q1 OK STATS 1 256\n` | Read the current depth and configured capacity as decimal integers. |
| `Q1 POP\n` | `Q1 OK TASK run backup\n` | Remove the oldest task and return its text. |
| `Q1 POP\n` | `Q1 OK EMPTY\n` | The queue is empty. The request completes immediately. |

Commands and status tokens are case-sensitive. `PUSH` takes **1–4000 printable ASCII bytes** after its separating space. Spaces within the task, including leading and trailing spaces, are preserved. `POP` and `STATS` take no arguments or trailing spaces.

| Error reply | Connection | Cause |
| --- | --- | --- |
| `Q1 ERR FULL` | Stays open | Task queue is full. |
| `Q1 ERR BAD_REQUEST` | Stays open | Empty line, nonprintable byte, unknown command, or invalid arguments. |
| `Q1 ERR VERSION` | Stays open | A printable, nonempty line has a first token other than `Q1`. |
| `Q1 ERR BUSY` | Closes | Pending connection queue is full. |
| `Q1 ERR LINE_TOO_LONG` | Closes | The line exceeded 4096 bytes before LF. |
| `Q1 ERR TRUNCATED` | Closes | The client closed its write side partway through a line. |
| `Q1 ERR TIMEOUT` | Closes | An active worker's deadline for reading a complete request expired. |

Closing error replies are best effort. A connection reset or write failure may prevent delivery. A clean EOF between requests ends the session silently. A partial, oversized, or otherwise invalid request never changes the task queue.

Read deadlines apply to the entire line, including when bytes arrive slowly. Write deadlines apply to the entire response. Server shutdown can close connections still waiting for admission and interrupt reads or writes on admitted connections. An operation takes effect before the server sends its response. If a connection drops after a complete `PUSH` or `POP`, the client may be unable to tell whether it took effect. A retried `PUSH` can create a duplicate and a `POP` can remove a task the client never receives.
