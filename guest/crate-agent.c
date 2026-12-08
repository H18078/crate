/* This Source Code Form is subject to the terms of the Mozilla Public
 * License, v. 2.0. If a copy of the MPL was not distributed with this
 * file, You can obtain one at https://mozilla.org/MPL/2.0/. */

/*
 * crate-agent: the guest end of a virtio console port.
 *
 * It attaches to one port of the app's choosing (by default the port named
 * "agent"), reads framed requests from it, runs programs, and streams their
 * output back as frames. No terminal is involved in either direction: no
 * line discipline, no echo, no ANSI, no prompt to recognise. Exit codes and
 * the split between stdout and stderr survive.
 *
 * Build:  cc -O2 -o crate-agent crate-agent.c
 *
 * Run:    crate-agent [port-name-or-device]
 *         crate-agent /dev/vport0p1
 *         crate-agent agent
 *
 * Frames, both directions, little-endian:
 *
 *   u8 type | u32 length | length bytes of payload
 *
 * Requests (app to guest):
 *
 *   'E' exec    u32 job, u8 flags (1 = merge stderr into stdout),
 *               cwd NUL, argv[0] NUL, argv[1] NUL, ..., an empty string.
 *   'I' stdin   u32 job, then the bytes to give the program.
 *   'C' cancel  u32 job, u8 signal (0 = SIGTERM, and SIGKILL two seconds on).
 *   'P' ping    nothing; answered with 'P'.
 *
 * Replies (guest to app):
 *
 *   'O' stdout  u32 job, bytes
 *   'S' stderr  u32 job, bytes
 *   'X' exit    u32 job, i32 status (exit code, or 128 + signal)
 *   'R' error   u32 job (0 for the agent itself), text
 *   'P' pong    nothing
 *
 * The agent never buffers more than one frame. A reply frame is written to
 * the port before the next is read, so an app that stops reading blocks the
 * guest: drain the port.
 */

#define _GNU_SOURCE

#include <dirent.h>
#include <errno.h>
#include <fcntl.h>
#include <poll.h>
#include <signal.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/types.h>
#include <sys/wait.h>
#include <time.h>
#include <unistd.h>

#define MAX_JOBS 8
#define MAX_FRAME (8u << 20)
#define MAX_ARGV 64
#define READ_CHUNK 65536
#define CANCEL_GRACE_MS 2000

enum {
    T_EXEC = 'E',
    T_STDIN = 'I',
    T_CANCEL = 'C',
    T_PING = 'P',
    T_OUT = 'O',
    T_ERR = 'S',
    T_EXIT = 'X',
    T_ERROR = 'R',
};

struct job {
    int used;
    uint32_t id;
    pid_t pid;
    int in_fd;   /* write end of the program's stdin, -1 when closed */
    int out_fd;  /* read end of its stdout, -1 at end of file */
    int err_fd;  /* read end of its stderr, -1 at end of file or merged */
    int exited;
    int status;
    int cancelled;
    long long kill_at; /* milliseconds, 0 when no deadline */
};

static struct job jobs[MAX_JOBS];
static int port = -1;

static long long now_ms(void)
{
    struct timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return (long long)ts.tv_sec * 1000 + ts.tv_nsec / 1000000;
}

static int write_all(int fd, const void *buf, size_t len)
{
    const unsigned char *p = buf;
    while (len > 0) {
        ssize_t n = write(fd, p, len);
        if (n < 0) {
            if (errno == EINTR)
                continue;
            return -1;
        }
        if (n == 0)
            return -1;
        p += n;
        len -= (size_t)n;
    }
    return 0;
}

static int send_frame(unsigned char type, const void *payload, uint32_t len)
{
    unsigned char header[5];
    header[0] = type;
    header[1] = (unsigned char)(len & 0xff);
    header[2] = (unsigned char)((len >> 8) & 0xff);
    header[3] = (unsigned char)((len >> 16) & 0xff);
    header[4] = (unsigned char)((len >> 24) & 0xff);
    if (write_all(port, header, sizeof header) != 0)
        return -1;
    if (len > 0 && write_all(port, payload, len) != 0)
        return -1;
    return 0;
}

static void send_error(uint32_t job, const char *text)
{
    unsigned char payload[4 + 256];
    size_t len = strlen(text);
    if (len > 256)
        len = 256;
    payload[0] = (unsigned char)(job & 0xff);
    payload[1] = (unsigned char)((job >> 8) & 0xff);
    payload[2] = (unsigned char)((job >> 16) & 0xff);
    payload[3] = (unsigned char)((job >> 24) & 0xff);
    memcpy(payload + 4, text, len);
    send_frame(T_ERROR, payload, (uint32_t)(4 + len));
}

static void send_output(struct job *job, unsigned char type, const unsigned char *bytes,
                        size_t len)
{
    unsigned char *payload = malloc(4 + len);
    if (!payload)
        return;
    payload[0] = (unsigned char)(job->id & 0xff);
    payload[1] = (unsigned char)((job->id >> 8) & 0xff);
    payload[2] = (unsigned char)((job->id >> 16) & 0xff);
    payload[3] = (unsigned char)((job->id >> 24) & 0xff);
    memcpy(payload + 4, bytes, len);
    send_frame(type, payload, (uint32_t)(4 + len));
    free(payload);
}

static struct job *job_of(uint32_t id)
{
    for (int i = 0; i < MAX_JOBS; i++) {
        if (jobs[i].used && jobs[i].id == id)
            return &jobs[i];
    }
    return NULL;
}

static struct job *free_job(void)
{
    for (int i = 0; i < MAX_JOBS; i++) {
        if (!jobs[i].used)
            return &jobs[i];
    }
    return NULL;
}

static void release(struct job *job)
{
    if (job->in_fd >= 0)
        close(job->in_fd);
    if (job->out_fd >= 0)
        close(job->out_fd);
    if (job->err_fd >= 0)
        close(job->err_fd);
    memset(job, 0, sizeof *job);
    job->in_fd = job->out_fd = job->err_fd = -1;
}

static void close_stdin(struct job *job)
{
    if (job->in_fd >= 0) {
        close(job->in_fd);
        job->in_fd = -1;
    }
}

/* Why a program could not be started, as the app sees it. */
static void exec_failed(struct job *job, const char *what)
{
    char text[256];
    snprintf(text, sizeof text, "%s: %s", what, strerror(errno));
    send_error(job->id, text);
}

static void start_job(uint32_t id, uint8_t flags, const char *cwd, char **argv)
{
    struct job *job = free_job();
    if (!job) {
        send_error(id, "the agent has as many programs running as it can");
        return;
    }
    memset(job, 0, sizeof *job);
    job->in_fd = job->out_fd = job->err_fd = -1;

    int in[2] = {-1, -1}, out[2] = {-1, -1}, err[2] = {-1, -1};
    if (pipe(in) != 0 || pipe(out) != 0 || (flags & 1 ? 0 : pipe(err)) != 0) {
        exec_failed(job, "pipe");
        goto fail;
    }

    pid_t pid = fork();
    if (pid < 0) {
        exec_failed(job, "fork");
        goto fail;
    }
    if (pid == 0) {
        /* The program. */
        setsid();
        dup2(in[0], 0);
        dup2(out[1], 1);
        dup2((flags & 1) ? out[1] : err[1], 2);
        close(in[0]);
        close(in[1]);
        close(out[0]);
        close(out[1]);
        if (port > 2)
            close(port);
        if (err[0] >= 0)
            close(err[0]);
        if (err[1] >= 0)
            close(err[1]);
        if (cwd[0] != '\0' && chdir(cwd) != 0) {
            fprintf(stderr, "crate-agent: chdir %s: %s\n", cwd, strerror(errno));
            _exit(126);
        }
        /* No environment comes over the wire: a command's output should not
         * depend on how the app's process happens to be configured. */
        setenv("PATH", "/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin", 1);
        setenv("HOME", getuid() == 0 ? "/root" : "/", 0);
        setenv("TERM", "dumb", 0);
        setenv("LANG", "C.UTF-8", 0);
        execvp(argv[0], argv);
        fprintf(stderr, "crate-agent: %s: %s\n", argv[0], strerror(errno));
        _exit(127);
    }

    close(in[0]);
    close(out[1]);
    if (err[1] >= 0)
        close(err[1]);

    job->used = 1;
    job->id = id;
    job->pid = pid;
    job->in_fd = in[1];
    job->out_fd = out[0];
    job->err_fd = (flags & 1) ? -1 : err[0];
    fcntl(job->in_fd, F_SETFL, O_NONBLOCK);
    fcntl(job->out_fd, F_SETFL, O_NONBLOCK);
    if (job->err_fd >= 0)
        fcntl(job->err_fd, F_SETFL, O_NONBLOCK);
    return;

fail:
    for (int i = 0; i < 2; i++) {
        if (in[i] >= 0)
            close(in[i]);
        if (out[i] >= 0)
            close(out[i]);
        if (err[i] >= 0)
            close(err[i]);
    }
}

/* Gives a program bytes on its standard input, waiting for it to read them.
 * Bounded, so an app's mistake cannot hold the agent forever. */
static void feed_stdin(struct job *job, const unsigned char *bytes, uint32_t len)
{
    long long deadline = now_ms() + 5000;
    while (len > 0 && job->in_fd >= 0) {
        ssize_t n = write(job->in_fd, bytes, len);
        if (n > 0) {
            bytes += n;
            len -= (uint32_t)n;
            continue;
        }
        if (n < 0 && errno != EAGAIN && errno != EWOULDBLOCK) {
            /* The program is gone or closed its input. */
            close_stdin(job);
            return;
        }
        if (now_ms() > deadline) {
            send_error(job->id, "the program is not reading its input");
            return;
        }
        struct pollfd p = {job->in_fd, POLLOUT, 0};
        poll(&p, 1, 100);
    }
}

static void cancel_job(struct job *job, int sig)
{
    if (job->exited)
        return;
    job->cancelled = 1;
    kill(job->pid, sig ? sig : SIGTERM);
    job->kill_at = now_ms() + CANCEL_GRACE_MS;
}

/* Reads one frame from the port. Returns 0 on a frame, -1 when the port is
 * gone. */
static int read_frame(unsigned char *type, unsigned char **payload, uint32_t *len)
{
    unsigned char header[5];
    size_t got = 0;
    while (got < sizeof header) {
        ssize_t n = read(port, header + got, sizeof header - got);
        if (n < 0) {
            if (errno == EINTR)
                continue;
            return -1;
        }
        if (n == 0)
            return -1;
        got += (size_t)n;
    }
    uint32_t length = (uint32_t)header[1] | ((uint32_t)header[2] << 8) |
                      ((uint32_t)header[3] << 16) | ((uint32_t)header[4] << 24);
    if (length > MAX_FRAME) {
        send_error(0, "a frame larger than 8 MiB");
        return -1;
    }
    unsigned char *buf = malloc(length ? length : 1);
    if (!buf)
        return -1;
    got = 0;
    while (got < length) {
        ssize_t n = read(port, buf + got, length - got);
        if (n < 0) {
            if (errno == EINTR)
                continue;
            free(buf);
            return -1;
        }
        if (n == 0) {
            free(buf);
            return -1;
        }
        got += (size_t)n;
    }
    *type = header[0];
    *payload = buf;
    *len = length;
    return 0;
}

static uint32_t get_u32(const unsigned char *p)
{
    return (uint32_t)p[0] | ((uint32_t)p[1] << 8) | ((uint32_t)p[2] << 16) |
           ((uint32_t)p[3] << 24);
}

static void handle_exec(const unsigned char *payload, uint32_t len)
{
    if (len < 5) {
        send_error(0, "an exec frame without a job or flags");
        return;
    }
    uint32_t id = get_u32(payload);
    uint8_t flags = payload[4];
    const char *cwd = (const char *)payload + 5;
    size_t left = len - 5;

    /* cwd, then the arguments, each NUL-terminated, ending with an empty
     * string. */
    size_t used = strnlen(cwd, left);
    if (used >= left) {
        send_error(id, "an exec frame whose working directory is not terminated");
        return;
    }
    left -= used + 1;
    const char *args = cwd + used + 1;

    char *argv[MAX_ARGV];
    int argc = 0;
    while (left > 0 && argc < MAX_ARGV) {
        size_t n = strnlen(args, left);
        if (n >= left) {
            send_error(id, "an exec frame whose arguments are not terminated");
            return;
        }
        if (n == 0)
            break;
        argv[argc++] = (char *)args;
        args += n + 1;
        left -= n + 1;
    }
    if (argc == 0) {
        send_error(id, "an exec frame without a program");
        return;
    }
    argv[argc] = NULL;
    start_job(id, flags, cwd, argv);
}

static void handle(const unsigned char *type, const unsigned char *payload, uint32_t len)
{
    switch (*type) {
    case T_EXEC:
        handle_exec(payload, len);
        break;
    case T_STDIN: {
        if (len < 4) {
            send_error(0, "a stdin frame without a job");
            return;
        }
        uint32_t id = get_u32(payload);
        struct job *job = job_of(id);
        if (!job)
            send_error(id, "no such program");
        else
            feed_stdin(job, payload + 4, len - 4);
        break;
    }
    case T_CANCEL: {
        if (len < 4)
            return;
        uint32_t id = get_u32(payload);
        int sig = len >= 5 ? payload[4] : 0;
        struct job *job = job_of(id);
        if (job)
            cancel_job(job, sig);
        break;
    }
    case T_PING:
        send_frame(T_PING, NULL, 0);
        break;
    default:
        break;
    }
}

static void drain(struct job *job, int *fd, unsigned char type)
{
    unsigned char buf[READ_CHUNK];
    for (;;) {
        ssize_t n = read(*fd, buf, sizeof buf);
        if (n > 0) {
            send_output(job, type, buf, (size_t)n);
            continue;
        }
        if (n == 0) {
            close(*fd);
            *fd = -1;
            return;
        }
        if (errno == EINTR)
            continue;
        if (errno == EAGAIN || errno == EWOULDBLOCK)
            return;
        close(*fd);
        *fd = -1;
        return;
    }
}

/* Finishes jobs whose program has exited and whose output is all read. */
static void reap(void)
{
    for (int i = 0; i < MAX_JOBS; i++) {
        struct job *job = &jobs[i];
        if (!job->used || job->exited)
            continue;
        int status = 0;
        pid_t done = waitpid(job->pid, &status, WNOHANG);
        if (done <= 0)
            continue;
        job->exited = 1;
        job->status = status;
        job->kill_at = 0;
        close_stdin(job);
    }
    for (int i = 0; i < MAX_JOBS; i++) {
        struct job *job = &jobs[i];
        if (!job->used || !job->exited)
            continue;
        if (job->out_fd >= 0 || job->err_fd >= 0)
            continue;
        int32_t code;
        if (WIFEXITED(job->status))
            code = WEXITSTATUS(job->status);
        else if (WIFSIGNALED(job->status))
            code = 128 + WTERMSIG(job->status);
        else
            code = -1;
        unsigned char payload[8];
        payload[0] = (unsigned char)(job->id & 0xff);
        payload[1] = (unsigned char)((job->id >> 8) & 0xff);
        payload[2] = (unsigned char)((job->id >> 16) & 0xff);
        payload[3] = (unsigned char)((job->id >> 24) & 0xff);
        memcpy(payload + 4, &code, 4);
        send_frame(T_EXIT, payload, sizeof payload);
        release(job);
    }
}

static void enforce_deadlines(void)
{
    long long now = now_ms();
    for (int i = 0; i < MAX_JOBS; i++) {
        struct job *job = &jobs[i];
        if (job->used && !job->exited && job->kill_at && now >= job->kill_at) {
            kill(job->pid, SIGKILL);
            job->kill_at = 0;
        }
    }
}

/* The port named `name`, as the kernel made it. */
static int find_port(const char *name, char *path, size_t path_len)
{
    const char *dir = "/sys/class/virtio-ports";
    DIR *d = opendir(dir);
    if (!d)
        return -1;
    int found = -1;
    struct dirent *entry;
    while ((entry = readdir(d)) != NULL) {
        if (entry->d_name[0] == '.')
            continue;
        char file[300];
        snprintf(file, sizeof file, "%s/%s/name", dir, entry->d_name);
        int fd = open(file, O_RDONLY);
        if (fd < 0)
            continue;
        char buf[64];
        ssize_t n = read(fd, buf, sizeof buf - 1);
        close(fd);
        if (n <= 0)
            continue;
        while (n > 0 && (buf[n - 1] == '\n' || buf[n - 1] == '\r'))
            n--;
        buf[n] = '\0';
        if (strcmp(buf, name) == 0) {
            snprintf(path, path_len, "/dev/%s", entry->d_name);
            found = 0;
            break;
        }
    }
    closedir(d);
    return found;
}

int main(int argc, char **argv)
{
    signal(SIGPIPE, SIG_IGN);
    for (int i = 0; i < MAX_JOBS; i++) {
        jobs[i].in_fd = jobs[i].out_fd = jobs[i].err_fd = -1;
    }

    const char *want = argc > 1 ? argv[1] : "agent";
    char path[300];
    if (want[0] == '/') {
        snprintf(path, sizeof path, "%s", want);
    } else if (find_port(want, path, sizeof path) != 0) {
        fprintf(stderr, "crate-agent: no port named %s\n", want);
        return 1;
    }

    /* The device node can appear a moment after the sysfs entry. */
    for (int attempt = 0; attempt < 50; attempt++) {
        port = open(path, O_RDWR);
        if (port >= 0)
            break;
        struct timespec ts = {0, 100 * 1000 * 1000};
        nanosleep(&ts, NULL);
    }
    if (port < 0) {
        fprintf(stderr, "crate-agent: %s: %s\n", path, strerror(errno));
        return 1;
    }
    fprintf(stderr, "crate-agent: listening on %s\n", path);

    for (;;) {
        struct pollfd fds[1 + MAX_JOBS * 2];
        struct job *owners[1 + MAX_JOBS * 2];
        int which[1 + MAX_JOBS * 2];
        int count = 0;
        fds[count].fd = port;
        fds[count].events = POLLIN;
        fds[count].revents = 0;
        owners[count] = NULL;
        which[count] = 0;
        count++;
        for (int i = 0; i < MAX_JOBS; i++) {
            struct job *job = &jobs[i];
            if (!job->used)
                continue;
            if (job->out_fd >= 0) {
                fds[count].fd = job->out_fd;
                fds[count].events = POLLIN;
                fds[count].revents = 0;
                owners[count] = job;
                which[count] = 1;
                count++;
            }
            if (job->err_fd >= 0) {
                fds[count].fd = job->err_fd;
                fds[count].events = POLLIN;
                fds[count].revents = 0;
                owners[count] = job;
                which[count] = 2;
                count++;
            }
        }

        int ready = poll(fds, (nfds_t)count, 500);
        if (ready < 0 && errno != EINTR) {
            fprintf(stderr, "crate-agent: poll: %s\n", strerror(errno));
            return 1;
        }
        if (ready > 0) {
            for (int i = 1; i < count; i++) {
                if (!(fds[i].revents & (POLLIN | POLLHUP | POLLERR)))
                    continue;
                if (fds[i].revents & POLLNVAL)
                    continue;
                struct job *job = owners[i];
                if (which[i] == 1 && job->out_fd >= 0)
                    drain(job, &job->out_fd, T_OUT);
                else if (which[i] == 2 && job->err_fd >= 0)
                    drain(job, &job->err_fd, T_ERR);
            }
            if (fds[0].revents & POLLIN) {
                unsigned char type = 0;
                unsigned char *payload = NULL;
                uint32_t len = 0;
                if (read_frame(&type, &payload, &len) != 0) {
                    fprintf(stderr, "crate-agent: the port is gone\n");
                    return 0;
                }
                handle(&type, payload, len);
                free(payload);
            } else if (fds[0].revents & (POLLHUP | POLLERR)) {
                return 0;
            }
        }
        reap();
        enforce_deadlines();
    }
}
