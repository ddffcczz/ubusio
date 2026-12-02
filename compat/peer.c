/*
 * Test peer for the ubusio compatibility bench, written against the
 * public libubus API. It publishes the object "compat.c":
 *
 *   echo {...}            replies with its arguments unchanged
 *   multi                 sends three replies {"i": 0..2}
 *   big {"size": n}       replies {"s": <n bytes>}
 *   status {"code": n}    returns status n
 *   notify {"wait": b}    notifies its subscribers with "c.note"
 *   subscribe {"path": s} subscribes the peer's subscriber to path
 *   last                  returns the last notification and event seen
 *   send {"type": s}      emits event s with {"from": "c"}
 *   stream {"n": n, "size": m}  sends n replies {"i": k, "s": <m bytes>}
 *   burst {"type": s, "n": n}  emits n events of type s ({"i": k}) at once
 *   fdwrite               writes "c-peer" to the descriptor the caller sent
 *   fdpipe                replies with the read end of a pipe holding "c-pipe"
 *
 * and listens for events matching "compat.ev.*".
 *
 * Usage: peer <socket>
 */
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>

#include <libubox/blobmsg.h>
#include <libubox/uloop.h>
#include <libubus.h>

static struct ubus_context *ctx;
static struct blob_buf b;
static struct blob_buf last_note;
static struct blob_buf last_event;
static char last_note_method[128];
static char last_event_type[128];
static int notes_seen;
static int events_seen;

static struct ubus_object compat_obj;
static struct ubus_subscriber compat_sub;
static struct ubus_event_handler compat_ev;

enum { BIG_SIZE, __BIG_MAX };
static const struct blobmsg_policy big_policy[] = {
	[BIG_SIZE] = { .name = "size", .type = BLOBMSG_TYPE_INT32 },
};

enum { STATUS_CODE, __STATUS_MAX };
static const struct blobmsg_policy status_policy[] = {
	[STATUS_CODE] = { .name = "code", .type = BLOBMSG_TYPE_INT32 },
};

enum { NOTIFY_WAIT, __NOTIFY_MAX };
static const struct blobmsg_policy notify_policy[] = {
	[NOTIFY_WAIT] = { .name = "wait", .type = BLOBMSG_TYPE_BOOL },
};

enum { PATH_VALUE, __PATH_MAX };
static const struct blobmsg_policy path_policy[] = {
	[PATH_VALUE] = { .name = "path", .type = BLOBMSG_TYPE_STRING },
};

enum { STREAM_N, STREAM_SIZE, __STREAM_MAX };
static const struct blobmsg_policy stream_policy[] = {
	[STREAM_N] = { .name = "n", .type = BLOBMSG_TYPE_INT32 },
	[STREAM_SIZE] = { .name = "size", .type = BLOBMSG_TYPE_INT32 },
};

enum { BURST_TYPE, BURST_N, __BURST_MAX };
static const struct blobmsg_policy burst_policy[] = {
	[BURST_TYPE] = { .name = "type", .type = BLOBMSG_TYPE_STRING },
	[BURST_N] = { .name = "n", .type = BLOBMSG_TYPE_INT32 },
};

enum { SEND_TYPE, __SEND_MAX };
static const struct blobmsg_policy send_policy[] = {
	[SEND_TYPE] = { .name = "type", .type = BLOBMSG_TYPE_STRING },
};

static int m_echo(struct ubus_context *c, struct ubus_object *obj,
		  struct ubus_request_data *req, const char *method,
		  struct blob_attr *msg)
{
	return ubus_send_reply(c, req, msg);
}

static int m_fdwrite(struct ubus_context *c, struct ubus_object *obj,
		     struct ubus_request_data *req, const char *method,
		     struct blob_attr *msg)
{
	int fd = ubus_request_get_caller_fd(req);

	if (fd < 0)
		return UBUS_STATUS_INVALID_ARGUMENT;
	if (write(fd, "c-peer", 6) != 6) {
		close(fd);
		return UBUS_STATUS_UNKNOWN_ERROR;
	}
	close(fd);
	return 0;
}

static int m_fdpipe(struct ubus_context *c, struct ubus_object *obj,
		    struct ubus_request_data *req, const char *method,
		    struct blob_attr *msg)
{
	int p[2];

	if (pipe(p))
		return UBUS_STATUS_UNKNOWN_ERROR;
	if (write(p[1], "c-pipe", 6) != 6) {
		close(p[0]);
		close(p[1]);
		return UBUS_STATUS_UNKNOWN_ERROR;
	}
	close(p[1]);
	ubus_request_set_fd(c, req, p[0]); /* closed by libubus after sending */
	return 0;
}

static int m_multi(struct ubus_context *c, struct ubus_object *obj,
		   struct ubus_request_data *req, const char *method,
		   struct blob_attr *msg)
{
	int i;

	for (i = 0; i < 3; i++) {
		blob_buf_init(&b, 0);
		blobmsg_add_u32(&b, "i", i);
		ubus_send_reply(c, req, b.head);
	}
	return 0;
}

static int m_big(struct ubus_context *c, struct ubus_object *obj,
		 struct ubus_request_data *req, const char *method,
		 struct blob_attr *msg)
{
	struct blob_attr *tb[__BIG_MAX];
	char *s;
	int n, ret;

	blobmsg_parse(big_policy, __BIG_MAX, tb, blob_data(msg), blob_len(msg));
	if (!tb[BIG_SIZE])
		return UBUS_STATUS_INVALID_ARGUMENT;
	n = blobmsg_get_u32(tb[BIG_SIZE]);
	if (n < 0 || n > 2 * 1024 * 1024)
		return UBUS_STATUS_INVALID_ARGUMENT;
	s = malloc(n + 1);
	if (!s)
		return UBUS_STATUS_UNKNOWN_ERROR;
	memset(s, 'z', n);
	s[n] = 0;
	blob_buf_init(&b, 0);
	blobmsg_add_string(&b, "s", s);
	free(s);
	ret = ubus_send_reply(c, req, b.head);
	return ret ? UBUS_STATUS_UNKNOWN_ERROR : 0;
}

static int m_status(struct ubus_context *c, struct ubus_object *obj,
		    struct ubus_request_data *req, const char *method,
		    struct blob_attr *msg)
{
	struct blob_attr *tb[__STATUS_MAX];

	blobmsg_parse(status_policy, __STATUS_MAX, tb, blob_data(msg), blob_len(msg));
	if (!tb[STATUS_CODE])
		return UBUS_STATUS_INVALID_ARGUMENT;
	return blobmsg_get_u32(tb[STATUS_CODE]);
}

static int m_notify(struct ubus_context *c, struct ubus_object *obj,
		    struct ubus_request_data *req, const char *method,
		    struct blob_attr *msg)
{
	struct blob_attr *tb[__NOTIFY_MAX];
	int timeout = -1;

	blobmsg_parse(notify_policy, __NOTIFY_MAX, tb, blob_data(msg), blob_len(msg));
	if (tb[NOTIFY_WAIT] && blobmsg_get_bool(tb[NOTIFY_WAIT]))
		timeout = 2000;
	blob_buf_init(&b, 0);
	blobmsg_add_string(&b, "from", "c");
	return ubus_notify(c, &compat_obj, "c.note", b.head, timeout);
}

static int m_subscribe(struct ubus_context *c, struct ubus_object *obj,
		       struct ubus_request_data *req, const char *method,
		       struct blob_attr *msg)
{
	struct blob_attr *tb[__PATH_MAX];
	uint32_t id;
	int ret;

	blobmsg_parse(path_policy, __PATH_MAX, tb, blob_data(msg), blob_len(msg));
	if (!tb[PATH_VALUE])
		return UBUS_STATUS_INVALID_ARGUMENT;
	ret = ubus_lookup_id(c, blobmsg_get_string(tb[PATH_VALUE]), &id);
	if (ret)
		return ret;
	return ubus_subscribe(c, &compat_sub, id);
}

static int m_last(struct ubus_context *c, struct ubus_object *obj,
		  struct ubus_request_data *req, const char *method,
		  struct blob_attr *msg)
{
	void *t;

	blob_buf_init(&b, 0);
	blobmsg_add_u32(&b, "notes", notes_seen);
	blobmsg_add_string(&b, "note_method", last_note_method);
	if (last_note.head) {
		t = blobmsg_open_table(&b, "note_data");
		blob_put_raw(&b, blob_data(last_note.head), blob_len(last_note.head));
		blobmsg_close_table(&b, t);
	}
	blobmsg_add_u32(&b, "events", events_seen);
	blobmsg_add_string(&b, "event_type", last_event_type);
	if (last_event.head) {
		t = blobmsg_open_table(&b, "event_data");
		blob_put_raw(&b, blob_data(last_event.head), blob_len(last_event.head));
		blobmsg_close_table(&b, t);
	}
	return ubus_send_reply(c, req, b.head);
}

static int m_send(struct ubus_context *c, struct ubus_object *obj,
		  struct ubus_request_data *req, const char *method,
		  struct blob_attr *msg)
{
	struct blob_attr *tb[__SEND_MAX];

	blobmsg_parse(send_policy, __SEND_MAX, tb, blob_data(msg), blob_len(msg));
	if (!tb[SEND_TYPE])
		return UBUS_STATUS_INVALID_ARGUMENT;
	blob_buf_init(&b, 0);
	blobmsg_add_string(&b, "from", "c");
	return ubus_send_event(c, blobmsg_get_string(tb[SEND_TYPE]), b.head);
}

static int m_burst(struct ubus_context *c, struct ubus_object *obj,
		   struct ubus_request_data *req, const char *method,
		   struct blob_attr *msg)
{
	struct blob_attr *tb[__BURST_MAX];
	int i, n, ret;

	blobmsg_parse(burst_policy, __BURST_MAX, tb, blob_data(msg), blob_len(msg));
	if (!tb[BURST_TYPE] || !tb[BURST_N])
		return UBUS_STATUS_INVALID_ARGUMENT;
	n = blobmsg_get_u32(tb[BURST_N]);
	for (i = 0; i < n; i++) {
		blob_buf_init(&b, 0);
		blobmsg_add_u32(&b, "i", i);
		ret = ubus_send_event(c, blobmsg_get_string(tb[BURST_TYPE]), b.head);
		if (ret)
			return ret;
	}
	return 0;
}

static int m_stream(struct ubus_context *c, struct ubus_object *obj,
		    struct ubus_request_data *req, const char *method,
		    struct blob_attr *msg)
{
	struct blob_attr *tb[__STREAM_MAX];
	int i, n, size = 0;
	char *s;

	blobmsg_parse(stream_policy, __STREAM_MAX, tb, blob_data(msg), blob_len(msg));
	if (!tb[STREAM_N])
		return UBUS_STATUS_INVALID_ARGUMENT;
	n = blobmsg_get_u32(tb[STREAM_N]);
	if (tb[STREAM_SIZE])
		size = blobmsg_get_u32(tb[STREAM_SIZE]);
	if (n < 0 || n > 100000 || size < 0 || size > 512 * 1024)
		return UBUS_STATUS_INVALID_ARGUMENT;
	s = malloc(size + 1);
	if (!s)
		return UBUS_STATUS_UNKNOWN_ERROR;
	memset(s, 'y', size);
	s[size] = 0;
	for (i = 0; i < n; i++) {
		blob_buf_init(&b, 0);
		blobmsg_add_u32(&b, "i", i);
		blobmsg_add_string(&b, "s", s);
		if (ubus_send_reply(c, req, b.head))
			break;
	}
	free(s);
	return 0;
}

static void copy_msg(struct blob_buf *dst, struct blob_attr *msg)
{
	blob_buf_init(dst, 0);
	if (msg)
		blob_put_raw(dst, blob_data(msg), blob_len(msg));
}

static int sub_cb(struct ubus_context *c, struct ubus_object *obj,
		  struct ubus_request_data *req, const char *method,
		  struct blob_attr *msg)
{
	notes_seen++;
	snprintf(last_note_method, sizeof(last_note_method), "%s", method);
	copy_msg(&last_note, msg);
	/* Answer with data so that NotifyWait sees a reply. */
	blob_buf_init(&b, 0);
	blobmsg_add_string(&b, "ack", "c");
	ubus_send_reply(c, req, b.head);
	return 0;
}

static void ev_cb(struct ubus_context *c, struct ubus_event_handler *ev,
		  const char *type, struct blob_attr *msg)
{
	events_seen++;
	snprintf(last_event_type, sizeof(last_event_type), "%s", type);
	copy_msg(&last_event, msg);
}

static const struct ubus_method compat_methods[] = {
	{ .name = "echo", .handler = m_echo },
	UBUS_METHOD_NOARG("multi", m_multi),
	UBUS_METHOD("big", m_big, big_policy),
	UBUS_METHOD("status", m_status, status_policy),
	UBUS_METHOD("notify", m_notify, notify_policy),
	UBUS_METHOD("subscribe", m_subscribe, path_policy),
	UBUS_METHOD_NOARG("last", m_last),
	UBUS_METHOD("send", m_send, send_policy),
	UBUS_METHOD("stream", m_stream, stream_policy),
	UBUS_METHOD("burst", m_burst, burst_policy),
	UBUS_METHOD_NOARG("fdwrite", m_fdwrite),
	UBUS_METHOD_NOARG("fdpipe", m_fdpipe),
};

static struct ubus_object_type compat_type =
	UBUS_OBJECT_TYPE("compat.c", compat_methods);

static struct ubus_object compat_obj = {
	.name = "compat.c",
	.type = &compat_type,
	.methods = compat_methods,
	.n_methods = ARRAY_SIZE(compat_methods),
};

int main(int argc, char **argv)
{
	if (argc != 2) {
		fprintf(stderr, "usage: %s <socket>\n", argv[0]);
		return 2;
	}
	uloop_init();
	ctx = ubus_connect(argv[1]);
	if (!ctx) {
		fprintf(stderr, "connect failed\n");
		return 1;
	}
	ubus_add_uloop(ctx);
	if (ubus_add_object(ctx, &compat_obj)) {
		fprintf(stderr, "add object failed\n");
		return 1;
	}
	compat_sub.cb = sub_cb;
	if (ubus_register_subscriber(ctx, &compat_sub)) {
		fprintf(stderr, "register subscriber failed\n");
		return 1;
	}
	compat_ev.cb = ev_cb;
	if (ubus_register_event_handler(ctx, &compat_ev, "compat.ev.*")) {
		fprintf(stderr, "register event handler failed\n");
		return 1;
	}
	printf("ready\n");
	fflush(stdout);
	uloop_run();
	ubus_free(ctx);
	uloop_done();
	return 0;
}
