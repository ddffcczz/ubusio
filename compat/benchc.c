/*
 * The libubus half of the ubusio vs libubus benchmark (compat/bench.sh),
 * written against the public libubus API only. It runs the same scenarios
 * as compat/benchgo against a running ubusd and the test peer
 * (compat/peer.c, object "compat.c") and prints the same tab separated
 * lines:
 *
 *   scenario <TAB> variant <TAB> metric <TAB> value
 *
 * Concurrent callers and object servers are separate processes (a
 * libubus context is not meant to be shared between threads).
 *
 * Usage: benchc <socket> [scenario...]   (default: all)
 */
#define _GNU_SOURCE
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>
#include <unistd.h>
#include <signal.h>
#include <sys/wait.h>

#include <libubox/blobmsg.h>
#include <libubox/uloop.h>
#include <libubus.h>

static const char *sock;
static struct blob_buf b;

static double now_us(void)
{
	struct timespec ts;

	clock_gettime(CLOCK_MONOTONIC, &ts);
	return ts.tv_sec * 1e6 + ts.tv_nsec / 1e3;
}

static void emit(const char *scenario, const char *variant, const char *metric, double v)
{
	printf("%s\t%s\t%s\t%.2f\n", scenario, variant, metric, v);
	fflush(stdout);
}

static void die(const char *what)
{
	fprintf(stderr, "benchc: %s\n", what);
	exit(1);
}

static struct ubus_context *dial(void)
{
	struct ubus_context *c = ubus_connect(sock);

	if (!c)
		die("cannot connect");
	return c;
}

static int cmp_double(const void *a, const void *b2)
{
	double x = *(const double *)a, y = *(const double *)b2;

	return x < y ? -1 : x > y;
}

static void latency(const char *scenario, const char *variant, double *s, int n)
{
	double sum = 0;
	int i;

	for (i = 0; i < n; i++)
		sum += s[i];
	qsort(s, n, sizeof(*s), cmp_double);
	emit(scenario, variant, "mean_us", sum / n);
	emit(scenario, variant, "p50_us", s[n / 2]);
	emit(scenario, variant, "p99_us", s[n * 99 / 100]);
}

static void resources(const char *scenario)
{
	char line[256];
	FILE *f = fopen("/proc/self/status", "r");

	if (!f)
		return;
	while (fgets(line, sizeof(line), f)) {
		long v;

		if (sscanf(line, "VmRSS: %ld", &v) == 1)
			emit(scenario, "-", "rss_kb", v);
		else if (sscanf(line, "Threads: %ld", &v) == 1)
			emit(scenario, "-", "threads", v);
	}
	fclose(f);
}

static void build_payload(int size)
{
	char *s = malloc(size + 1);

	memset(s, 'x', size);
	s[size] = 0;
	blob_buf_init(&b, 0);
	blobmsg_add_string(&b, "s", s);
	free(s);
}

static void data_cb(struct ubus_request *req, int type, struct blob_attr *msg)
{
	/* The reply is consumed like any client would: parsed by libubus
	 * and handed over; nothing is copied. */
	(void)req; (void)type; (void)msg;
}

static void call_echo(struct ubus_context *c, uint32_t id)
{
	if (ubus_invoke(c, id, "echo", b.head, data_cb, NULL, 10000))
		die("echo failed");
}

static uint32_t lookup(struct ubus_context *c, const char *path)
{
	uint32_t id;

	if (ubus_lookup_id(c, path, &id))
		die("lookup failed");
	return id;
}

static void call_seq(void)
{
	static const struct { const char *name; int size, n; } cases[] = {
		{ "small", 1, 3000 }, { "1KiB", 1024, 3000 }, { "64KiB", 64 << 10, 500 },
	};
	struct ubus_context *c = dial();
	uint32_t id = lookup(c, "compat.c");
	size_t k;
	int i;

	for (k = 0; k < sizeof(cases) / sizeof(cases[0]); k++) {
		double *s = malloc(cases[k].n * sizeof(*s));

		build_payload(cases[k].size);
		for (i = 0; i < 100; i++)
			call_echo(c, id);
		for (i = 0; i < cases[k].n; i++) {
			double t = now_us();

			/* Both sides reuse the object id: the Go client caches
			 * lookups. */
			call_echo(c, id);
			s[i] = now_us() - t;
		}
		latency("call_seq", cases[k].name, s, cases[k].n);
		free(s);
	}
	resources("call_seq");
	ubus_free(c);
}

static void call_conc(void)
{
	static const int counts[] = { 1, 8, 64 };
	size_t k;

	for (k = 0; k < sizeof(counts) / sizeof(counts[0]); k++) {
		int n = counts[k], i, fds[2];
		long total = 0;

		if (pipe(fds))
			die("pipe");
		for (i = 0; i < n; i++) {
			if (fork() == 0) {
				struct ubus_context *c = dial();
				uint32_t id = lookup(c, "compat.c");
				long count = 0;
				double t0;

				/* Time from after the connection is set up, like the
				 * Go side, which dials before it starts the clock. */
				build_payload(1);
				t0 = now_us();
				while (now_us() - t0 < 2e6) {
					call_echo(c, id);
					count++;
				}
				if (write(fds[1], &count, sizeof(count)) != sizeof(count))
					_exit(1);
				_exit(0);
			}
		}
		for (i = 0; i < n; i++) {
			long count = 0;

			if (read(fds[0], &count, sizeof(count)) != sizeof(count))
				die("child failed");
			total += count;
			wait(NULL);
		}
		close(fds[0]);
		close(fds[1]);
		{
			char v[16];

			snprintf(v, sizeof(v), "%d", n);
			/* Every caller ran for 2 s of its own. */
			emit("call_conc", v, "calls_per_s", total / 2.0);
		}
	}
}

/* --- events --- */

#define EVENTS 5000

static int ev_count;
static struct uloop_timeout ev_poll;

static void ev_handler(struct ubus_context *c, struct ubus_event_handler *h,
		       const char *type, struct blob_attr *msg)
{
	ev_count++;
}

static void ev_check(struct uloop_timeout *t)
{
	if (ev_count >= EVENTS)
		uloop_end();
	else
		uloop_timeout_set(t, 1);
}

static void ev_giveup(struct uloop_timeout *t)
{
	uloop_end();
}

static void events(void)
{
	struct ubus_context *c = dial();
	struct ubus_event_handler h = { .cb = ev_handler };
	uint32_t id = lookup(c, "compat.c");
	double start;
	int i;

	start = now_us();
	for (i = 0; i < EVENTS; i++) {
		blob_buf_init(&b, 0);
		blobmsg_add_u32(&b, "i", i);
		if (ubus_send_event(c, "compat.ev.bench", b.head))
			die("send_event failed");
	}
	emit("events", "send", "events_per_s", EVENTS / ((now_us() - start) / 1e6));

	uloop_init();
	ubus_add_uloop(c);
	if (ubus_register_event_handler(c, &h, "bench.burst"))
		die("register_event_handler failed");
	blob_buf_init(&b, 0);
	blobmsg_add_string(&b, "type", "bench.burst");
	blobmsg_add_u32(&b, "n", EVENTS);
	start = now_us();
	if (ubus_invoke(c, id, "burst", b.head, NULL, NULL, 10000))
		die("burst failed");
	ev_poll.cb = ev_check;
	uloop_timeout_set(&ev_poll, 1);
	{
		struct uloop_timeout giveup = { .cb = ev_giveup };

		uloop_timeout_set(&giveup, 10000);
		uloop_run();
		uloop_timeout_cancel(&giveup);
	}
	if (ev_count >= EVENTS)
		emit("events", "receive", "events_per_s", EVENTS / ((now_us() - start) / 1e6));
	else
		emit("events", "receive", "received_of_5000", ev_count);
	resources("events");
	uloop_done();
	ubus_free(c);
}

/* --- object registration and handler round trip --- */

static int ping_handler(struct ubus_context *c, struct ubus_object *obj,
			struct ubus_request_data *req, const char *method,
			struct blob_attr *msg)
{
	blob_buf_init(&b, 0);
	blobmsg_add_u32(&b, "ok", 1);
	return ubus_send_reply(c, req, b.head);
}

static const struct ubus_method ping_methods[] = {
	{ .name = "ping", .handler = ping_handler },
};
static struct ubus_object_type ping_type = UBUS_OBJECT_TYPE("bench.obj", ping_methods);
static struct ubus_object ping_obj = {
	.name = "bench.obj", .type = &ping_type,
	.methods = ping_methods, .n_methods = 1,
};

static pid_t spawn_server(int n_empty, double *register_us)
{
	int fds[2];
	pid_t pid;

	if (pipe(fds))
		die("pipe");
	pid = fork();
	if (pid == 0) {
		struct ubus_context *c = dial();
		double t = now_us(), took;
		int i;

		uloop_init();
		ubus_add_uloop(c);
		if (n_empty) {
			for (i = 0; i < n_empty; i++) {
				struct ubus_object *o = calloc(1, sizeof(*o));
				char *name = malloc(32);

				snprintf(name, 32, "bench.list.%04d", i);
				o->name = name;
				if (ubus_add_object(c, o))
					die("add_object failed");
			}
		} else if (ubus_add_object(c, &ping_obj)) {
			die("add_object failed");
		}
		took = now_us() - t;
		if (write(fds[1], &took, sizeof(took)) != sizeof(took))
			_exit(1);
		uloop_run();
		_exit(0);
	}
	if (read(fds[0], register_us, sizeof(*register_us)) != sizeof(*register_us))
		die("server did not start");
	close(fds[0]);
	close(fds[1]);
	return pid;
}

static void object(void)
{
	struct ubus_context *c = dial();
	double reg, *s = malloc(3000 * sizeof(*s));
	pid_t srv = spawn_server(0, &reg);
	uint32_t id = lookup(c, "bench.obj");
	int i;

	emit("object", "register", "us", reg);
	blob_buf_init(&b, 0);
	for (i = 0; i < 100; i++)
		if (ubus_invoke(c, id, "ping", b.head, data_cb, NULL, 10000))
			die("ping failed");
	for (i = 0; i < 3000; i++) {
		double t = now_us();

		if (ubus_invoke(c, id, "ping", b.head, data_cb, NULL, 10000))
			die("ping failed");
		s[i] = now_us() - t;
	}
	latency("object", "invoke", s, 3000);
	resources("object");
	free(s);
	kill(srv, SIGKILL);
	waitpid(srv, NULL, 0);
	ubus_free(c);
}

/* --- listing --- */

static int listed;

static void list_cb(struct ubus_context *c, struct ubus_object_data *o, void *priv)
{
	listed++;
}

static void lookup_list(void)
{
	struct ubus_context *c = dial();
	double reg, s[30];
	pid_t srv = spawn_server(1000, &reg);
	int i;

	for (i = 0; i < 30; i++) {
		double t = now_us();

		listed = 0;
		if (ubus_lookup(c, "bench.list.*", list_cb, NULL))
			die("lookup failed");
		if (listed != 1000)
			die("wrong number of objects listed");
		s[i] = now_us() - t;
	}
	latency("lookup_list", "1000_objects", s, 30);
	resources("lookup_list");
	kill(srv, SIGKILL);
	waitpid(srv, NULL, 0);
	ubus_free(c);
}

static void cold_start(void)
{
	double s[300];
	int i;

	build_payload(1);
	for (i = 0; i < 300; i++) {
		double t = now_us();
		struct ubus_context *c = dial();

		call_echo(c, lookup(c, "compat.c"));
		ubus_free(c);
		s[i] = now_us() - t;
	}
	latency("cold_start", "connect+lookup+call", s, 300);
}

int main(int argc, char **argv)
{
	static const struct { const char *name; void (*fn)(void); } all[] = {
		{ "call_seq", call_seq }, { "call_conc", call_conc }, { "events", events },
		{ "object", object }, { "lookup_list", lookup_list }, { "cold_start", cold_start },
	};
	size_t k;
	int i;

	if (argc < 2) {
		fprintf(stderr, "usage: %s <socket> [scenario...]\n", argv[0]);
		return 2;
	}
	sock = argv[1];
	for (k = 0; k < sizeof(all) / sizeof(all[0]); k++) {
		int want = argc == 2;

		for (i = 2; i < argc; i++)
			if (!strcmp(argv[i], all[k].name))
				want = 1;
		if (want)
			all[k].fn();
	}
	return 0;
}
