# Push notifications

A phone cannot keep a connection open in the background, so the daemon tells it
that a question waits. The way goes through a relay, because only the holder of
the app's Apple push key can reach the published app:

    rafikid  ->  relay  ->  Apple  ->  phone

The texts are encrypted by the daemon for one phone. The relay and Apple see
that a server pushed to a phone and when, and the number on the icon. What the
relay stores is listed in
[its README](https://github.com/graveland/rafiki-relay#what-the-relay-sees).

## What it needs

- A database and `RAFIKI_SECRETS_KEY`, which `rafiki setup` writes. The key that
  signs the pushes is sealed with it in `conversations.push_server_key`.
- Outgoing HTTPS to the relay.
- Nothing else: `push.relays` in `rafikid.toml` has the relay of the published
  app as its default. An empty list turns push off. See
  [`[push]`](../reference/rafikid-config.md#push).

Several daemons on one database share the key, and with it the phones. They need
the same `RAFIKI_SECRETS_KEY`. When that is replaced, the old key can no longer
be opened: the app then says that push is not available, and deleting the row of
`conversations.push_server_key` makes the next start use a new key, which every
phone accepts when its app is opened.

## What a phone is told

- A **question** that waits for you: a new one, a changed one, or a reply of the
  agent. When you replied in its thread, the text is what the agent wrote back. Several of one agent within five seconds are one notification.
- A **notice**: what a top-level agent says with `notify_operator`, which needs no
  answer. A tap opens the agent. An agent can send five in ten minutes. The Mac
  app shows notices too, and one that you saw there does not reach the phone.
- **Trouble** of a top-level agent: a turn or a compaction failed, or its budget is used up.
  The phone hears of the same trouble of one agent once an hour, and the notification goes
  away when the agent works again.
- A **result**: what a top-level agent records with `agent_result`. It stays open until you
  have seen it or the agent records another one.
- A **memory proposal**: a change of your standing instructions that an agent wants and
  you approve or reject. Several of one agent within five seconds are one notification.
- The **number** on the icon: how many questions wait, and how many proposals and results
  are open if the phone is told of them.
- Which of these **no longer wait**, so that their notifications go away. iOS
  allows this two or three times an hour, so it can take a while.

The daemon reads a record again when it sends, and one that was answered or decided in
the meantime is not announced. A phone chooses which kinds it wants. While
the Mac app is in use, notifications wait 45 seconds for an answer there. What could not be sent for an hour is dropped.

## Phones and logins

A phone belongs to the login it was added with. When that token is revoked, or
the user is removed, the phone gets nothing more, whichever daemon or command did
it. When a login expires, the phone waits until it is signed in again.

A phone is `gone` when the relay no longer has its permit, for example after the
app was deleted. It gets notifications again once the app is opened on it.

## The message

The format is defined by `Seal` and `Message` in `pkg/push/message.go`. A sealed
message is HPKE (RFC 9180) with X25519, HKDF-SHA256 and ChaCha20-Poly1305, bound
to the permit. Inside is JSON with an Ed25519 signature of the server over the
permit and the text. Every message has the same size, so a long text is cut; the
app loads the whole question when it is opened.

The calls are in
[the control protocol](../reference/control-protocol.md#push-notifications-getpushsetup-putpushdevice-listpushdevices-deletepushdevice-testpush-reportactivity-watchnotices-seenotice).
