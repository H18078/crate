# A channel of the app's own: console ports and the guest agent

A virtio console has always been one port: the guest's `hvc0`, a stream of
bytes for a terminal. With `VIRTIO_CONSOLE_F_MULTIPORT` it can have more, and
the extra ones are not terminals at all — each is a plain byte channel with a
name, `/dev/vport0p1` in the guest. That is the piece an app needs to run a
command and read its output: the engine carries bytes, the guest runs a small
agent that turns those bytes into `fork`/`exec` and back.

This is the layout for an app that embeds crate as a shell: no desktop, no
terminal emulator, no parsing of prompts and ANSI.

## Why not the console

`hvc0` is a tty. Running commands through it means implementing a terminal
emulator, guessing where the prompt ends, losing the exit code, and mixing
stdout with stderr. A port has none of that: it is a character device whose
reads and writes are exactly the bytes sent, so an agent can put a small
framing protocol on it. Port 0 stays the console, for boot messages and for
rescuing a guest whose agent is not running.

## Wiring

    app (iOS)                         guest
    ├─ crate_config_add_console(...)  → port 0: hvc0, boot log, rescue shell
    ├─ crate_config_add_console_port("agent") → port 1: /dev/vport0p1
    │      output callback: frames   ←   crate-agent writes frames
    │      crate_console_write_port →    crate-agent reads frames, fork/exec
    └─ state callback: READY → OPEN when the agent opens the port

Port numbers are 1, 2, ... in the order they were added; port 0 is the
console. Up to 32 ports per console.

```c
crate_config *config = crate_config_new();

crate_console_callbacks console = {
    .size = sizeof console,
    .output = on_console_output,   /* hvc0: boot log */
};
uint32_t cons;
crate_config_add_console(config, CRATE_CONSOLE_VIRTIO, &console, &cons);

crate_console_port_callbacks agent = {
    .size = sizeof agent,
    .context = self,
    .output = on_agent_bytes,      /* frames from the agent */
    .state = on_agent_state,       /* READY, OPEN, CLOSED */
};
uint32_t port;
crate_config_add_console_port(config, cons, "agent", &agent, &port);
```

`on_agent_state` is how the app knows the guest is ready for work: `READY`
means the driver has the port, `OPEN` means `crate-agent` has it open. Until
`OPEN`, `crate_console_write_port` takes nothing.

## The guest side

`guest/crate-agent.c` is a single file with no dependencies:

    cc -O2 -o /usr/local/bin/crate-agent crate-agent.c

It takes the port's name (or its device path) and runs until the port goes
away:

    crate-agent agent

A systemd unit, so it starts with the machine and restarts if it dies:

    [Unit]
    Description=crate agent
    After=dev-vport0p1.device

    [Service]
    ExecStart=/usr/local/bin/crate-agent agent
    Restart=always
    RestartSec=1

    [Install]
    WantedBy=multi-user.target

Run it as the user the app's commands should run as. As root (the default for
a system unit) every command runs as root inside the guest — which is fine
when the guest is the sandbox, and wrong when it is not.

## Frames

Both directions, little-endian, five-byte header:

    u8 type | u32 length | length bytes

Requests, app → guest:

| Type | Payload | Meaning |
|---|---|---|
| `E` | `u32 job`, `u8 flags`, `cwd\0`, `argv[0]\0`, …, `\0` | Run a program. `flags` bit 0 merges stderr into stdout. The argument list ends with an empty string. |
| `I` | `u32 job`, bytes | Give the program bytes on stdin. |
| `C` | `u32 job`, `u8 signal` | Signal it. 0 means `SIGTERM`, then `SIGKILL` two seconds later. |
| `P` | — | Ping; answered with `P`. |

Replies, guest → app:

| Type | Payload | Meaning |
|---|---|---|
| `O` | `u32 job`, bytes | Its stdout. |
| `S` | `u32 job`, bytes | Its stderr. |
| `X` | `u32 job`, `i32 status` | It ended: exit code, or 128 + signal. |
| `R` | `u32 job`, text | An error; job 0 is the agent's own. |
| `P` | — | Pong. |

Up to eight programs run at once; a ninth `E` is answered with `R`. A frame is
at most 8 MiB. Output is streamed as it is produced, so a long build shows
progress instead of a pause.

Two things the app must do:

- **Reassemble frames.** `output` is called with whatever bytes arrived; a
  frame may be split across calls and several may arrive in one. Buffer until
  the header's length is satisfied.
- **Drain the port.** The agent writes a frame before it reads the next, so an
  app that stops reading stops the guest. The engine itself never buffers.

`crate_console_write_port` returns how many bytes it took; a short write means
the guest has no buffers posted yet. Keep the rest and try again from
`input_ready`, which fires on a vCPU thread.

## A shell tool in thirty lines

```c
static void run(struct app *a, const char *const *argv)
{
    uint8_t frame[4096];
    size_t n = 0;
    frame[n++] = 'E';
    uint32_t len_at = n; n += 4;
    put_u32(frame + n, a->next_job); a->next_job++;
    n += 4;
    frame[n++] = 0;                 /* flags */
    n += put_str(frame + n, "/root");
    for (int i = 0; argv[i]; i++)
        n += put_str(frame + n, argv[i]);
    frame[n++] = 0;                 /* end of the argument list */
    put_u32(frame + len_at, (uint32_t)(n - len_at - 4));
    while (n > 0) {
        size_t w = crate_console_write_port(a->machine, a->console, a->port, frame, n);
        if (w == 0)
            break;                  /* input_ready will say when */
        memmove(frame, frame + w, n - w);
        n -= w;
    }
}
```

## What this does not do

- **No file transfer.** A shell has `cat`, `base64`, `tar` and `dd`; an app
  that needs to put a file in can run `bash -lc 'cat > /tmp/x'` and feed the
  bytes as stdin. A `fs` port with `read`/`write`/`list` is the natural next
  step if that proves clumsy.
- **No terminal.** No window size, no line discipline, no job control, no
  `SIGWINCH`. Programs that insist on a tty (`top`, `vim` without `-e`) need
  port 0 and a real terminal emulator in the app, or `script(1)` in the guest.
- **No flow-control credits.** Backpressure is the port's own: no buffers, no
  bytes taken.
- **No multiplexing beyond the job id.** Eight jobs, one port. More ports are
  cheap if the app wants a channel per tool.
