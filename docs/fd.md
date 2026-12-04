# File descriptor passing

How ubus passes file descriptors and what the library implements.
Sources: ubus `libubus-io.c` (`writev_retry`, `recv_retry`,
`ubus_handle_data`), `libubus-req.c` (`ubus_invoke_fd`,
`ubus_complete_deferred_request`, `ubus_process_req_msg`),
`libubus-obj.c` (`ubus_process_invoke`), `libubus.h`
(`ubus_request_set_fd`, `ubus_request_get_caller_fd`), `ubusd_main.c`
(`client_cb`), `ubusd_proto.c` (`ubusd_proto_receive_message`,
`ubus_proto_send_msg_from_blob`, `ubusd_handle_response`) and `ubusd.c`
(`ubus_msg_writev`), at the commits of [compatibility.md](compatibility.md).
The relevant code is the same in both releases, except that 25.12 closes
descriptors that nobody takes more carefully (`ubusd_proto.c`
`ubus_msg_close_fd`, `libubus.c`/`libubus-io.c` cleanup of unowned
descriptors); 21.02 can leak them in the daemon or client.

## Wire format

A descriptor travels as `SCM_RIGHTS` ancillary data of the `sendmsg` that
writes the **first bytes** of a message (header plus whatever else fits).
Exactly one descriptor per message; if the socket takes only part of the
message, the rest follows without it. A receiver therefore gets the
descriptor with the recvmsg that reads the first bytes of the header,
which may be a partial read. libubus and ubusd offer a buffer for one
descriptor and attach the one received to the message being read.

## Which messages carry descriptors

| Message | Direction | Descriptor |
|---|---|---|
| INVOKE | caller -> ubusd -> object owner | kept and forwarded by ubusd; `ubus_invoke_fd` sends, handlers read it with `ubus_request_get_caller_fd` (libubus closes it after the handler returns unless taken) |
| STATUS | object owner -> ubusd -> caller | kept and forwarded; the owner sets it with `ubus_request_set_fd` before the status is sent (immediate or deferred completion); the caller gets it in `fd_cb` of the request |
| DATA, NOTIFY, all others | | closed by ubusd on receipt (`ubusd_proto_receive_message`); libubus closes it too |

So a method can receive one descriptor with the call and return one with
its final status; data replies cannot carry one.

## Library

- `Conn.CallFD` / `CallIDFD`: send an `*os.File` with the request and
  return the descriptor attached to the final status. The library does
  not take ownership of the descriptor it sends (the kernel duplicates
  it); the returned file belongs to the caller.
- `Request.TakeFD` returns the caller's descriptor (the caller of
  `TakeFD` owns it); one not taken is closed when the handler returns.
  `Request.SetReplyFD` attaches a duplicate to the final status.
- Descriptors are received as `*os.File` (close-on-exec). The receive
  path tracks every descriptor until it reaches its consumer: those of
  dropped messages, of requests that are abandoned, of queued handlers
  that never run and of requests never completed are closed, at the latest
  when the connection is closed. One descriptor per message is kept;
  extra ones are closed.
- Like libubus, descriptors nobody asked for are closed on arrival: only
  `CallFD`/`CallIDFD` requests accept one, and a request keeps at most one.
  A hostile object owner therefore cannot make a process hold descriptors
  by flooding it with statuses. Descriptors are not counted in the memory
  budget; they are bounded as described.
- **Received descriptors are untrusted.** The file may be a FIFO or socket
  that blocks on read or write, a directory, a device or an `O_PATH`
  descriptor. `Stat` it, use deadlines (they work on pipes and sockets)
  and never use it as the directory of an `*at` call.
- If the kernel truncates or the library cannot parse the ancillary data
  of a message, a descriptor may have been lost: `Stats.FDsLost` counts
  such messages and `CallFD` returns the reply with `ErrFDLost` and no file
  (a descriptor that did arrive is closed) when it was the final status. Kernels differ here (Linux flags `MSG_CTRUNC`; the
  receive buffer takes 32 descriptors, more are truncated).
- On Linux the receive path takes up to 4096 bytes per `recvmsg` (needed
  to see the ancillary data), so one receive can hold several messages;
  the rest of a longer message is read exactly. A descriptor is given to
  the last message that starts in the received data. This relies on two
  properties of Linux unix stream sockets: a receive ends after the data a
  descriptor was sent with, and ubusd writes each message with its own
  `sendmsg`, with the descriptor on its first bytes. On other systems each
  header is received on its own with `recvmsg` and the body read after it.
- Platforms without `SCM_RIGHTS` (build tag `!unix`) compile; sending
  fails with `ErrFDUnsupported`.

## Verification state

Tested against the in-process stand-in (which implements the forwarding
and closing rules above) with real pipes, split headers, extra
descriptors and leak checks. `TestCompatFDGo`, the C-peer scenario
`TestCompatFD` (the `fdwrite`/`fdpipe` methods of `compat/peer.c`) and the
lifecycle stress with descriptors pass against the real ubusd and libubus
on two physical boards (OpenWrt 25.12.5 on arm64, OpenWrt 21.02.2 on
ARMv7), on an arm64 virtual machine (21.02 and 25.12) and, with x86-64
test binaries under emulation, against that machine's arm64 ubusd; see
[compatibility.md](compatibility.md#verification-of-v020). An x86-64
ubusd has not been used.
