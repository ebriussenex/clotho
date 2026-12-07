# Messages

Every message is one line of JSON:

```json
{
  "src": "c1",
  "dest": "n1",
  "body": { "type": "send", "msg_id": 1, "key": "k1", "msg": 42 }
}
```

- `src`, `dest`: node or client ids.
- `body.type`: the message kind.
- `body.msg_id`: set by the sender, unique per sender.
- `body.in_reply_to`: in a reply, the `msg_id` of the request it answers.

The examples below show only `body`, and leave out the `msg_id` of replies.

## Startup

The first message a node receives is `init`. It names the node and the whole cluster:

```json
{"type": "init", "msg_id": 1, "node_id": "n1", "node_ids": ["n1", "n2", "n3"]}
{"type": "init_ok", "in_reply_to": 1}
```

## Client requests

A client may send any request to any node.

### `send`

Appends `msg` (any JSON value) to the log `key` and returns its offset.

```json
{"type": "send", "msg_id": 1, "key": "k1", "msg": 42}
{"type": "send_ok", "in_reply_to": 1, "offset": 7}
```

### `poll`

Reads each log starting at the given offset. Each message comes as `[offset, msg]`.

```json
{"type": "poll", "msg_id": 2, "offsets": {"k1": 6, "k2": 0}}
{"type": "poll_ok", "in_reply_to": 2, "msgs": {"k1": [[6, 41], [7, 42]], "k2": [[0, "a"]]}}
```

### `commit_offsets`

Remembers the offsets the client has consumed. A committed offset never moves back.

```json
{"type": "commit_offsets", "msg_id": 3, "offsets": {"k1": 7}}
{"type": "commit_offsets_ok", "in_reply_to": 3}
```

### `list_committed_offsets`

```json
{"type": "list_committed_offsets", "msg_id": 4, "keys": ["k1", "k2"]}
{"type": "list_committed_offsets_ok", "in_reply_to": 4, "offsets": {"k1": 7}}
```

### Errors

Any request may be answered with an error instead:

```json
{
  "type": "error",
  "in_reply_to": 1,
  "code": 0,
  "text": "owner did not reply in time"
}
```

The code says whether the request took effect:

| Code | Meaning                 | The request                       |
| ---- | ----------------------- | --------------------------------- |
| 11   | temporarily unavailable | was not executed; may be retried  |
| 12   | malformed request       | was not executed                  |
| 0    | timeout                 | may or may not have been executed |
| 13   | crash                   | may or may not have been executed |

`text` tells the errors that share a code apart, for example `node is overloaded` and `node is
shutting down` (both 11), or `owner did not reply in time` and `commit partially applied`
(both 0).

## Inter-node messages

Every key has one owner node. A node executes requests for the keys it owns and forwards the
rest to their owners in a `fwd` message, then answers the client itself.

`fwd` wraps the forwarded request in `payload`:

- `request_id`: the same for every retry of one request, so the owner executes a write at
  most once and answers a retry with the remembered reply. `incarnation` changes on every
  start of the sending node, `seq` counts its requests.
- `watermark`: the lowest `seq` the sender still waits for; the owner forgets replies to older
  requests.
- `msg_id` is new on every retry; a reply to any of them completes the request.

Messages travel between nodes as base64 of their JSON text.

### `send` to a key owned by another node

A client sends `send` to `n1`, the key `k1` is owned by `n2`:

```
c1 → n1   {"type": "send", "msg_id": 1, "key": "k1", "msg": 42}
n1 → n2   {"type": "fwd", "msg_id": 17, "request_id": {"incarnation": 913, "seq": 5},
           "watermark": 5, "payload": {"type": "send", "key": "k1", "msg": "NDI="}}
n2 → n1   {"type": "fwd_ok", "in_reply_to": 17, "payload": {"type": "send_ok", "offset": 7}}
n1 → c1   {"type": "send_ok", "in_reply_to": 1, "offset": 7}
```

### Requests with several keys

`poll`, `commit_offsets` and `list_committed_offsets` may name keys of several owners. The node
splits the keys by owner, serves its own, sends one `fwd` per other owner with only that
owner's keys, and merges the replies into one answer.

A forwarded `poll_ok` gives, per key, the offset of the first message and the messages in a
row:

```
c1 → n1   {"type": "poll", "msg_id": 2, "offsets": {"k1": 6, "k2": 0}}
n1 → n2   {"type": "fwd", "msg_id": 18, "request_id": {"incarnation": 913, "seq": 6},
           "watermark": 6, "payload": {"type": "poll", "offsets": {"k1": 6}}}
n2 → n1   {"type": "fwd_ok", "in_reply_to": 18,
           "payload": {"type": "poll_ok", "msgs": {"k1": [6, ["NDE=", "NDI="]]}}}
n1 → c1   {"type": "poll_ok", "in_reply_to": 2, "msgs": {"k1": [[6, 41], [7, 42]], "k2": [[0, "a"]]}}
```

If an owner cannot be reached, `poll` returns what the other owners gave;
`list_committed_offsets` and `commit_offsets` return an error.

### Errors from the owner

The owner answers `fwd` with the same `error` message as a client. The node then answers the
client with an error of its own: for example, `11 node is shutting down` if the owner is
stopping, or `0 owner did not reply in time` if the owner did not answer before the forward
deadline.
