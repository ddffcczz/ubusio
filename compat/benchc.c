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
#include <sys/prctl.h>
#include <sys/resource.h>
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

/* cpu_us is the user and system time this process has used so far. */
static double cpu_us(void)
{
	struct rusage u;

	if (getrusage(RUSAGE_SELF, &u))
		die("getrusage");
	return (u.ru_utime.tv_sec + u.ru_stime.tv_sec) * 1e6 +
	       u.ru_utime.tv_usec + u.ru_stime.tv_usec;
}

struct mem {
	long rss, pss; /* pss < 0: rss is the approximate VmRSS */
};

/* mem_kb is the resident (Rss) and proportional (Pss) set size of this
 * process, summed from the page tables. A kernel without
 * /proc/<pid>/smaps_rollup (CONFIG_PROC_PAGE_MONITOR) only gives the
 * approximate VmRSS, which is reported under its own name. */
static struct mem mem_kb(void)
{
	char line[256];
	FILE *f = fopen("/proc/self/smaps_rollup", "r");
	struct mem m = { 0, 0 };
	int exact = f != NULL;

	if (!f) {
		f = fopen("/proc/self/status", "r");
		m.pss = -1;
	}
	if (!f)
		die("cannot read memory figures");
	while (fgets(line, sizeof(line), f)) {
		if (exact) {
			sscanf(line, "Rss: %ld", &m.rss);
			sscanf(line, "Pss: %ld", &m.pss);
		} else {
			sscanf(line, "VmRSS: %ld", &m.rss);
		}
	}
	fclose(f);
	if (!m.rss)
		die("no memory figures");
	return m;
}

static void emit_mem(const char *scenario, const char *variant, long rss, long pss)
{
	if (pss < 0) {
		emit(scenario, variant, "client_vmrss_kb_sum", rss);
		return;
	}
	emit(scenario, variant, "client_rss_kb_sum", rss);
	emit(scenario, variant, "client_pss_kb_sum", pss);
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
		int n = counts[k], i, fds[2], mems[2], ready[2], start[2], measure[2], leave[2];
		struct { long count; double cpu; } r;
		struct mem m;
		long total = 0, rss = 0, pss = 0;
		double cpu = 0;
		char end;

		if (pipe(fds) || pipe(mems) || pipe(ready) || pipe(start) || pipe(measure) ||
		    pipe(leave))
			die("pipe");
		for (i = 0; i < n; i++) {
			pid_t pid = fork();

			if (pid < 0)
				die("fork");
			if (pid == 0) {
				/* A child closes every pipe it has written to, so
				 * that the parent sees the end of the file, and not
				 * a hang, when another child dies before writing. */
				close(fds[0]);
				close(mems[0]);
				close(ready[0]);
				close(start[1]);
				close(measure[1]);
				close(leave[1]);
				struct ubus_context *c = dial();
				uint32_t id = lookup(c, "compat.c");
				long count = 0;
				double t0, c0;

				/* The load starts when every caller is connected, like
				 * on the Go side, which dials before it starts the
				 * clock. */
				build_payload(1);
				if (write(ready[1], "r", 1) != 1)
					_exit(1);
				close(ready[1]);
				if (read(start[0], &end, 1) != 0)
					_exit(1);
				c0 = cpu_us();
				t0 = now_us();
				while (now_us() - t0 < 2e6) {
					call_echo(c, id);
					count++;
				}
				r.count = count;
				r.cpu = cpu_us() - c0;
				if (write(fds[1], &r, sizeof(r)) != sizeof(r))
					_exit(1);
				close(fds[1]);
				/* Memory is read while all callers are alive and
				 * connected: wait until every load window is over,
				 * and stay until every one has been read. */
				if (read(measure[0], &end, 1) != 0)
					_exit(1);
				m = mem_kb();
				if (write(mems[1], &m, sizeof(m)) != sizeof(m))
					_exit(1);
				close(mems[1]);
				if (read(leave[0], &end, 1) != 0)
					_exit(1);
				_exit(0);
			}
		}
		close(ready[1]);
		close(fds[1]);
		close(mems[1]);
		for (i = 0; i < n; i++)
			if (read(ready[0], &end, 1) != 1)
				die("child did not start");
		close(start[1]);
		for (i = 0; i < n; i++) {
			if (read(fds[0], &r, sizeof(r)) != sizeof(r))
				die("child failed");
			total += r.count;
			cpu += r.cpu;
		}
		close(measure[1]);
		for (i = 0; i < n; i++) {
			if (read(mems[0], &m, sizeof(m)) != sizeof(m))
				die("child failed");
			rss += m.rss;
			pss = m.pss < 0 ? -1 : pss + m.pss;
		}
		close(leave[1]);
		for (i = 0; i < n; i++)
			wait(NULL);
		close(measure[0]);
		close(leave[0]);
		close(ready[0]);
		close(start[0]);
		close(fds[0]);
		close(mems[0]);
		{
			char v[16];

			snprintf(v, sizeof(v), "%d", n);
			/* Every caller ran for 2 s, from a common start. */
			emit("call_conc", v, "calls_per_s", total / 2.0);
			emit("call_conc", v, "client_cpu_us_per_call", cpu / total);
			emit("call_conc", v, "client_cpu_cores", cpu / 2e6);
			/* One process per caller: shared pages count once in each. */
			emit_mem("call_conc", v, rss, pss);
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

/* libubus publishes the name of an object only when it has a type, so the
 * objects of the listing scenario get one without methods. */
static struct ubus_object_type list_type = { .name = "bench.list" };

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

		/* Do not outlive a client that gave up. */
		prctl(PR_SET_PDEATHSIG, SIGKILL);
		uloop_init();
		ubus_add_uloop(c);
		if (n_empty) {
			for (i = 0; i < n_empty; i++) {
				struct ubus_object *o = calloc(1, sizeof(*o));
				char *name = malloc(32);

				snprintf(name, 32, "bench.list.%04d", i);
				o->name = name;
				o->type = &list_type;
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

/* idle measures a connected client that has made one call and then waits. */
static void idle(void)
{
	struct ubus_context *c = dial();

	build_payload(1);
	call_echo(c, lookup(c, "compat.c"));
	sleep(2);
	{
		struct mem m = mem_kb();

		emit_mem("idle", "-", m.rss, m.pss);
	}
	resources("idle");
	ubus_free(c);
}

/* once is what one run of a short lived client does. */
static void once(void)
{
	struct ubus_context *c = dial();

	build_payload(1);
	call_echo(c, lookup(c, "compat.c"));
	ubus_free(c);
}

/* cold_exec times whole processes: start, connect, lookup, call, exit. */
static void cold_exec(void)
{
	double s[300];
	int i;

	for (i = 0; i < 300; i++) {
		double t = now_us();
		int status;
		pid_t pid = fork();

		if (pid == 0) {
			execl("/proc/self/exe", "benchc", sock, "once", (char *)NULL);
			_exit(127);
		}
		if (pid < 0 || waitpid(pid, &status, 0) != pid || status)
			die("client process failed");
		s[i] = now_us() - t;
	}
	latency("cold_exec", "process", s, 300);
}

int main(int argc, char **argv)
{
	static const struct { const char *name; void (*fn)(void); } all[] = {
		{ "idle", idle }, { "call_seq", call_seq }, { "call_conc", call_conc }, { "events", events },
		{ "object", object }, { "lookup_list", lookup_list }, { "cold_start", cold_start },
		{ "cold_exec", cold_exec },
	};
	size_t k;
	int i;

	if (argc < 2) {
		fprintf(stderr, "usage: %s <socket> [scenario...]\n", argv[0]);
		return 2;
	}
	sock = argv[1];
	if (argc == 3 && !strcmp(argv[2], "once")) {
		once();
		return 0;
	}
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
