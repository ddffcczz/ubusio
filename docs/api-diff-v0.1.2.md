# Exported API: current tree against v0.1.2

The output of `./scripts/apidiff.sh v0.1.2`, with the import path of
`blobmsg` shortened. The script exits with an error if
an exported item of the root package or of `blobmsg` was removed or its
declaration changed. It exited 0: 64 items were added to the root
package, nothing was removed or changed, and `blobmsg` is unchanged.

The one source level effect an addition can have: `Stats` got new fields,
so a composite literal of `Stats` without field names no longer compiles.

The comparison covers declarations only. Changes of behaviour are listed
in [CHANGELOG.md](../CHANGELOG.md).

```
== package .: 160 items in v0.1.2
added:
  const MessageAddObject MessageType = 6
  const MessageData MessageType = 2
  const MessageHello MessageType = 0
  const MessageInvoke MessageType = 5
  const MessageLookup MessageType = 4
  const MessageNotify MessageType = 10
  const MessagePing MessageType = 3
  const MessageRemoveObject MessageType = 7
  const MessageStatus MessageType = 1
  const MessageSubscribe MessageType = 8
  const MessageUnsubscribe MessageType = 9
  const MonitorBoth MonitorDirection = 0
  const MonitorFromClient MonitorDirection = 2
  const MonitorToClient MonitorDirection = 1
  field MonitorEvent.Active bool
  field MonitorEvent.Client uint32
  field MonitorEvent.Data blobmsg.Table
  field MonitorEvent.Err error
  field MonitorEvent.Group string
  field MonitorEvent.HasStatus bool
  field MonitorEvent.Method string
  field MonitorEvent.MsgSeq uint16
  field MonitorEvent.NoReply bool
  field MonitorEvent.ObjectID uint32
  field MonitorEvent.ObjectType uint32
  field MonitorEvent.Path string
  field MonitorEvent.Peer uint32
  field MonitorEvent.Raw []byte
  field MonitorEvent.Seq uint16
  field MonitorEvent.Signature blobmsg.Table
  field MonitorEvent.Status Status
  field MonitorEvent.Target uint32
  field MonitorEvent.ToClient bool
  field MonitorEvent.Type MessageType
  field MonitorEvent.User string
  field Stats.DroppedMonitorMessages uint64
  field Stats.DroppedReplies uint64
  field Stats.FDsLost uint64
  func MonitorExcludeSelf func() MonitorOption
  func MonitorOnly func(d MonitorDirection) MonitorOption
  func MonitorTypes func(types ...MessageType) MonitorOption
  method Conn.CallFD func(ctx context.Context, path string, method string, args any, fd *os.File) (blobmsg.Table, *os.File, error)
  method Conn.CallIDFD func(ctx context.Context, id uint32, method string, args any, fd *os.File) (blobmsg.Table, *os.File, error)
  method Conn.Monitor func(ctx context.Context, handler func(MonitorEvent), opts ...MonitorOption) (*Monitor, error)
  method Conn.Shutdown func(ctx context.Context) error
  method MessageType.String func() string
  method Monitor.Close func() error
  method Monitor.CloseOnDone func(ctx context.Context)
  method Monitor.Dropped func() uint64
  method Monitor.Missed func() uint64
  method Request.SetReplyFD func(f *os.File) error
  method Request.TakeFD func() *os.File
  type MessageType uint8
  type Monitor struct
  type MonitorDirection uint8
  type MonitorEvent struct
  type MonitorOption func(*Monitor)
  var ErrFDLost error
  var ErrFDUnsupported error
  var ErrInvalidFD error
  var ErrMonitorActive error
  var ErrShutdownAborted error
  var ErrShutdownInHandler error
  var ErrShuttingDown error
== package blobmsg: 67 items in v0.1.2
added:
  (nothing)
```
