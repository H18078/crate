// This Source Code Form is subject to the terms of the Mozilla Public
// License, v. 2.0. If a copy of the MPL was not distributed with this
// file, You can obtain one at https://mozilla.org/MPL/2.0/.

//! A virtio console (VIRTIO 1.2, section 5.3), with one port or, when the app
//! asks for more, with multiport.
//!
//! One port is Linux's `hvc0`, and costs one notification per batch of bytes
//! where the PL011 costs an exit per byte, which is why it exists beside the
//! UART. With `VIRTIO_CONSOLE_F_MULTIPORT` the console has as many ports as
//! the app listed: port 0 is still `hvc0`, and every further port becomes a
//! character device of its own, `/dev/vport0p1` onwards, named as the app
//! named it. A program in the guest opens one of those and talks to the app
//! over it, which is how an app gets a channel that carries bytes and not a
//! terminal: the guest's `bash`, an agent of the app's own, a file transfer.
//!
//! # Queues
//!
//! The layout is the one Linux's driver expects (`init_vqs`): port 0 on
//! queues 0 and 1, the control pair on 2 and 3, then port `i` (2 and up) on
//! queues `2i` and `2i + 1`. Ports receive on the even queue and transmit on
//! the odd one, which for port 0 makes 0 receive and 1 transmit.
//!
//! The control receive queue (2, device to driver) carries `PORT_ADD`,
//! `PORT_NAME`, `CONSOLE_PORT` and `PORT_OPEN`; the control transmit queue
//! (3, driver to device) carries `DEVICE_READY`, `PORT_READY` and `PORT_OPEN`
//! — whose value is 0 when the port closes; there is no separate event for
//! that. The device says nothing until the driver sends
//! `DEVICE_READY`; after that each port gets `PORT_ADD`, and once the driver
//! answers `PORT_READY` its name, whether it is the console, and that the
//! host side is connected (`PORT_OPEN`), without which the driver holds the
//! guest's writes back.
//!
//! Nothing is buffered on the app's behalf in either direction, as everywhere
//! else in crate: bytes the guest has no buffer for are left with the app,
//! which is told when to try again.

use std::collections::VecDeque;
use std::sync::{Arc, Mutex};

use crate_core::warn;

use super::{
    Activation, F_VERSION_1, ID_CONSOLE, Interrupt, Queue, VirtioDevice, read_config_bytes,
};

const QUEUE_SIZE: u16 = 64;
const MAX_WRITE: usize = 1 << 20;
/// The most ports one console offers.
pub const MAX_PORTS: usize = 32;
/// The longest name a port may carry.
pub const MAX_NAME: usize = 31;

const F_MULTIPORT: u64 = 1 << 1;

/// `struct virtio_console_control`, plus the name a `PORT_NAME` appends.
const CTRL_HDR: usize = 8;

// The events of include/uapi/linux/virtio_console.h, which the VIRTIO
// specification defines.
const EV_DEVICE_READY: u16 = 0;
const EV_PORT_ADD: u16 = 1;
const EV_PORT_READY: u16 = 3;
const EV_CONSOLE_PORT: u16 = 4;
const EV_PORT_OPEN: u16 = 6;
const EV_PORT_NAME: u16 = 7;

pub type Output = Arc<dyn Fn(&[u8]) + Send + Sync>;
/// Told when the guest posts buffers after `ConsolePort::write` turned bytes
/// away.
pub type InputReady = Arc<dyn Fn() + Send + Sync>;
/// Told what became of a port: see [`PortEvent`].
pub type StateSink = Arc<dyn Fn(PortEvent) + Send + Sync>;

/// What the guest did with a port.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum PortEvent {
    /// The driver acknowledged the port (`PORT_READY`): it is now a device in
    /// the guest, and may have receive buffers posted.
    Ready,
    /// A process in the guest opened it (`PORT_OPEN`): something is listening.
    Open,
    /// It closed it (`PORT_OPEN` with value 0), or the machine reset.
    Closed,
}

/// One port of a console, as the app describes it.
pub struct PortConfig {
    /// What the guest sees as the port's name (`/sys/class/virtio-ports/`).
    pub name: String,
    /// Bytes the guest wrote to this port, on whichever thread wrote them.
    pub output: Output,
    /// Told when the port can take bytes again.
    pub input_ready: Option<InputReady>,
    /// Told when the guest acknowledges, opens or closes the port.
    pub state: Option<StateSink>,
}

impl PortConfig {
    pub fn new(name: impl Into<String>, output: Output) -> Self {
        PortConfig {
            name: name.into(),
            output,
            input_ready: None,
            state: None,
        }
    }
}

#[derive(Default)]
struct Receiver {
    queue: Option<(Queue, Arc<Interrupt>)>,
    /// `write` took fewer bytes than it was offered since the guest last
    /// posted buffers.
    starved: bool,
    ready: Option<InputReady>,
}

impl Receiver {
    fn fill(&mut self, bytes: &[u8]) -> usize {
        let Some((queue, interrupt)) = &mut self.queue else {
            return 0;
        };
        let mut taken = 0;
        while taken < bytes.len() {
            let chain = match queue.pop() {
                Ok(Some(chain)) => chain,
                Ok(None) => break,
                Err(e) => {
                    warn!("virtio-console: {e}");
                    break;
                }
            };
            let n = chain
                .write_all(queue.memory(), &bytes[taken..])
                .unwrap_or(0);
            if queue.add_used(chain.head, n as u32).is_err() {
                break;
            }
            taken += n;
        }
        if taken > 0 && queue.needs_interrupt() {
            interrupt.signal_used();
        }
        taken
    }
}

#[derive(Default)]
struct Transmitter {
    queue: Option<(Queue, Arc<Interrupt>)>,
}

#[derive(Default)]
struct Status {
    ready: bool,
    open: bool,
}

struct PortInner {
    index: u32,
    name: String,
    output: Output,
    state: Option<StateSink>,
    rx: Mutex<Receiver>,
    tx: Mutex<Transmitter>,
    status: Mutex<Status>,
}

impl PortInner {
    /// The app's side of one port.
    fn write(&self, bytes: &[u8]) -> usize {
        let mut rx = self.rx.lock().unwrap();
        let taken = rx.fill(bytes);
        rx.starved |= taken < bytes.len();
        taken
    }

    /// The guest posted receive buffers: whoever was waiting on this port may
    /// write again.
    fn posted(&self) {
        let mut rx = self.rx.lock().unwrap();
        if !rx.starved {
            return;
        }
        rx.starved = false;
        let ready = rx.ready.clone();
        drop(rx);
        if let Some(ready) = ready {
            ready();
        }
    }

    /// Guest to app: everything the driver put on the port's transmit queue.
    fn transmit(&self) {
        loop {
            let payload = {
                let mut tx = self.tx.lock().unwrap();
                let tx: &mut Transmitter = &mut tx;
                let Some((queue, interrupt)) = &mut tx.queue else {
                    return;
                };
                let chain = match queue.pop() {
                    Ok(Some(chain)) => chain,
                    Ok(None) => return,
                    Err(e) => {
                        warn!("virtio-console: {e}");
                        return;
                    }
                };
                let bytes = match chain.read_all(queue.memory(), MAX_WRITE) {
                    Ok(bytes) => bytes,
                    Err(e) => {
                        warn!("virtio-console: {e}");
                        Vec::new()
                    }
                };
                if queue.add_used(chain.head, 0).is_err() {
                    return;
                }
                if queue.needs_interrupt() {
                    interrupt.signal_used();
                }
                bytes
            };
            if !payload.is_empty() {
                (self.output)(&payload);
            }
        }
    }

    fn mark_ready(&self) {
        let mut status = self.status.lock().unwrap();
        if status.ready {
            return;
        }
        status.ready = true;
        drop(status);
        self.emit(PortEvent::Ready);
    }

    fn set_open(&self, open: bool) {
        let mut status = self.status.lock().unwrap();
        if status.open == open {
            return;
        }
        status.open = open;
        drop(status);
        self.emit(if open {
            PortEvent::Open
        } else {
            PortEvent::Closed
        });
    }

    fn reset_state(&self) {
        let mut status = self.status.lock().unwrap();
        let was_open = status.open;
        status.ready = false;
        status.open = false;
        drop(status);
        if was_open {
            self.emit(PortEvent::Closed);
        }
    }

    fn emit(&self, event: PortEvent) {
        if let Some(state) = &self.state {
            state(event);
        }
    }

    fn is_open(&self) -> bool {
        self.status.lock().unwrap().open
    }
}

/// The app's end of one port: write to it, learn when it is open.
#[derive(Clone)]
pub struct ConsolePort(Arc<PortInner>);

impl ConsolePort {
    /// The port's number in the device, 0 being the console itself.
    pub fn index(&self) -> u32 {
        self.0.index
    }

    /// The name the guest sees.
    pub fn name(&self) -> &str {
        &self.0.name
    }

    /// Bytes for the guest to read on this port. Never blocks: returns how
    /// many were taken, which is none until the driver has acknowledged the
    /// port and posted buffers. The app offers the rest when `input_ready`
    /// says so.
    pub fn write(&self, bytes: &[u8]) -> usize {
        self.0.write(bytes)
    }

    pub fn set_input_ready(&self, ready: InputReady) {
        self.0.rx.lock().unwrap().ready = Some(ready);
    }

    /// Whether a process in the guest has the port open.
    pub fn is_open(&self) -> bool {
        self.0.is_open()
    }
}

/// The console's own port, 0, as the machine hands it out.
pub type ConsoleInput = ConsolePort;

/// One control message waiting for a buffer the driver posted.
struct Message {
    id: u32,
    event: u16,
    value: u16,
    name: Vec<u8>,
}

struct Control {
    /// Device to driver.
    rx: Option<(Queue, Arc<Interrupt>)>,
    /// Driver to device.
    tx: Option<(Queue, Arc<Interrupt>)>,
    /// The driver has sent `DEVICE_READY`; before that the device is silent.
    device_ready: bool,
    /// Messages still to send, oldest first.
    outbox: VecDeque<Message>,
}

impl Control {
    /// Writes one control message into a buffer the driver posted. Returns
    /// false if it posted none, so the caller tries again when it does.
    fn send(&mut self, message: &Message) -> bool {
        let Some((queue, interrupt)) = &mut self.rx else {
            return false;
        };
        let total = CTRL_HDR + message.name.len();
        let chain = match queue.pop() {
            Ok(Some(chain)) => chain,
            Ok(None) => return false,
            Err(e) => {
                warn!("virtio-console: {e}");
                return false;
            }
        };
        // A buffer too small for the whole message would truncate a name;
        // hand it back untouched and wait for another.
        if (chain.writable_len() as usize) < total {
            let _ = queue.add_used(chain.head, 0);
            return false;
        }
        let mut bytes = [0u8; CTRL_HDR + MAX_NAME];
        bytes[0..4].copy_from_slice(&message.id.to_le_bytes());
        bytes[4..6].copy_from_slice(&message.event.to_le_bytes());
        bytes[6..8].copy_from_slice(&message.value.to_le_bytes());
        bytes[CTRL_HDR..total].copy_from_slice(&message.name);
        let written = chain
            .write_all(queue.memory(), &bytes[..total])
            .unwrap_or(0);
        if queue.add_used(chain.head, written as u32).is_err() {
            return false;
        }
        if queue.needs_interrupt() {
            interrupt.signal_used();
        }
        true
    }

    /// Sends whatever announcements the driver has room for.
    fn flush(&mut self) {
        if !self.device_ready {
            return;
        }
        while let Some(message) = self.outbox.pop_front() {
            if !self.send(&message) {
                self.outbox.push_front(message);
                return;
            }
        }
    }

    /// The driver's control messages.
    fn receive(&mut self, ports: &[Arc<PortInner>]) {
        let Control {
            tx,
            device_ready,
            outbox,
            ..
        } = self;
        let Some((queue, interrupt)) = tx else {
            return;
        };
        let mut used = false;
        loop {
            let chain = match queue.pop() {
                Ok(Some(chain)) => chain,
                Ok(None) => break,
                Err(e) => {
                    warn!("virtio-console: {e}");
                    break;
                }
            };
            let bytes = chain.read_all(queue.memory(), 1 << 16).unwrap_or_default();
            if queue.add_used(chain.head, 0).is_err() {
                break;
            }
            used = true;
            if bytes.len() < CTRL_HDR {
                warn!("virtio-console: a control message of {} bytes", bytes.len());
                continue;
            }
            let id = u32::from_le_bytes([bytes[0], bytes[1], bytes[2], bytes[3]]);
            let event = u16::from_le_bytes([bytes[4], bytes[5]]);
            let value = u16::from_le_bytes([bytes[6], bytes[7]]);
            match event {
                EV_DEVICE_READY if value != 0 => {
                    *device_ready = true;
                    for (index, _) in ports.iter().enumerate() {
                        let value = if index == 0 { 1 } else { 0 };
                        outbox.push_back(Message {
                            id: index as u32,
                            event: EV_PORT_ADD,
                            value,
                            name: Vec::new(),
                        });
                    }
                }
                EV_PORT_READY if value != 0 => {
                    let Some(port) = ports.get(id as usize) else {
                        warn!("virtio-console: PORT_READY for port {id}");
                        continue;
                    };
                    port.mark_ready();
                    let name = port.name.as_bytes();
                    let name = &name[..name.len().min(MAX_NAME)];
                    outbox.push_back(Message {
                        id,
                        event: EV_PORT_NAME,
                        value: name.len() as u16,
                        name: name.to_vec(),
                    });
                    if id == 0 {
                        // This is the console: the driver creates hvc0 for it.
                        outbox.push_back(Message {
                            id,
                            event: EV_CONSOLE_PORT,
                            value: 1,
                            name: Vec::new(),
                        });
                    }
                    // The app is always connected; without this the driver
                    // holds the guest's writes back.
                    outbox.push_back(Message {
                        id,
                        event: EV_PORT_OPEN,
                        value: 1,
                        name: Vec::new(),
                    });
                }
                EV_PORT_OPEN => {
                    if let Some(port) = ports.get(id as usize) {
                        port.set_open(value != 0);
                    }
                }
                _ => {}
            }
        }
        if used && queue.needs_interrupt() {
            interrupt.signal_used();
        }
    }
}

pub struct Console {
    ports: Vec<Arc<PortInner>>,
    multiport: bool,
    queue_sizes: Vec<u16>,
    config: [u8; 12],
    control: Option<Control>,
}

impl Console {
    /// A console with one port, the guest's `hvc0`.
    pub fn new(output: Output) -> Self {
        Console::with_ports(vec![PortConfig::new("console", output)])
    }

    /// A console with the ports the app listed. Port 0 is the console itself;
    /// with more than one port the device offers multiport, and the others
    /// become `/dev/vport0pN` in the guest under the names given here.
    pub fn with_ports(ports: Vec<PortConfig>) -> Self {
        assert!(!ports.is_empty(), "a virtio console has at least one port");
        assert!(
            ports.len() <= MAX_PORTS,
            "a virtio console has at most {MAX_PORTS} ports"
        );
        let multiport = ports.len() > 1;
        let queues = if multiport { ports.len() * 2 + 2 } else { 2 };
        let mut config = [0u8; 12];
        config[4..8].copy_from_slice(&(ports.len() as u32).to_le_bytes());
        Console {
            ports: ports
                .into_iter()
                .enumerate()
                .map(|(index, port)| {
                    Arc::new(PortInner {
                        index: index as u32,
                        name: port.name,
                        output: port.output,
                        state: port.state,
                        rx: Mutex::new(Receiver {
                            queue: None,
                            starved: false,
                            ready: port.input_ready,
                        }),
                        tx: Mutex::new(Transmitter::default()),
                        status: Mutex::new(Status::default()),
                    })
                })
                .collect(),
            multiport,
            queue_sizes: vec![QUEUE_SIZE; queues],
            config,
            control: None,
        }
    }

    /// The app's end of port `index`.
    pub fn port(&self, index: usize) -> Option<ConsolePort> {
        self.ports.get(index).map(|port| ConsolePort(port.clone()))
    }

    /// Port 0, the console's own input.
    pub fn input(&self) -> ConsoleInput {
        ConsolePort(self.ports[0].clone())
    }

    pub fn port_count(&self) -> usize {
        self.ports.len()
    }

    /// Which port queue `index` belongs to, and whether it is the transmit
    /// side. None for the control queues and for queues nobody owns.
    fn port_of(&self, index: usize) -> Option<(usize, bool)> {
        if index < 2 {
            return Some((0, index == 1));
        }
        if !self.multiport || index < 4 {
            return None;
        }
        let port = (index - 2) / 2;
        (port < self.ports.len()).then_some((port, index % 2 == 1))
    }
}

impl VirtioDevice for Console {
    fn device_id(&self) -> u32 {
        ID_CONSOLE
    }

    fn features(&self) -> u64 {
        if self.multiport {
            F_VERSION_1 | F_MULTIPORT
        } else {
            F_VERSION_1
        }
    }

    fn queue_max_sizes(&self) -> &[u16] {
        &self.queue_sizes
    }

    fn read_config(&self, offset: u64, data: &mut [u8]) {
        read_config_bytes(&self.config, offset, data);
    }

    fn activate(&mut self, activation: Activation) {
        let mut queues = activation.queues.into_iter();
        for port in &self.ports {
            let rx = queues.next();
            let tx = queues.next();
            let interrupt = activation.interrupt.clone();
            port.rx.lock().unwrap().queue = rx.map(|queue| (queue, interrupt.clone()));
            port.tx.lock().unwrap().queue = tx.map(|queue| (queue, interrupt));
        }
        if !self.multiport {
            return;
        }
        let interrupt = activation.interrupt.clone();
        self.control = Some(Control {
            rx: queues.next().map(|queue| (queue, interrupt.clone())),
            tx: queues.next().map(|queue| (queue, interrupt)),
            device_ready: false,
            outbox: VecDeque::new(),
        });
    }

    fn notify(&mut self, index: u16) {
        let index = index as usize;
        if let Some((port, transmit)) = self.port_of(index) {
            let port = &self.ports[port];
            if transmit {
                port.transmit();
            } else {
                port.posted();
            }
            return;
        }
        let Console {
            control: Some(control),
            ports,
            ..
        } = self
        else {
            return;
        };
        match index {
            // The driver posted control receive buffers.
            2 => control.flush(),
            // The driver sent a control message.
            3 => {
                control.receive(ports.as_slice());
                control.flush();
            }
            _ => {}
        }
    }

    fn reset(&mut self) {
        for port in &self.ports {
            {
                let mut rx = port.rx.lock().unwrap();
                rx.queue = None;
                rx.starved = false;
            }
            port.tx.lock().unwrap().queue = None;
            port.reset_state();
        }
        self.control = None;
    }
}

#[cfg(test)]
mod tests {
    use super::super::queue::QueueConfig;
    use super::super::queue::testing::*;
    use super::*;
    use crate_core::irq::{IrqLine, LevelRecorder};

    /// Rings for queue `i`: its own descriptor table, available ring and used
    /// ring, so that several queues can be driven at once.
    fn rings(i: u64) -> QueueConfig {
        QueueConfig {
            size: 8,
            ready: true,
            desc: RAM_BASE + i * 0x8000,
            driver: RAM_BASE + i * 0x8000 + 0x1000,
            device: RAM_BASE + i * 0x8000 + 0x2000,
        }
    }

    fn memory_at(offset: u64) -> u64 {
        RAM_BASE + 0x60000 + offset
    }

    fn activated(memory: &Arc<crate_core::memory::GuestMemory>, queues: usize) -> Activation {
        Activation {
            memory: Arc::clone(memory),
            queues: (0..queues as u64)
                .map(|i| Queue::new(Arc::clone(memory), rings(i)))
                .collect(),
            interrupt: Interrupt::new(IrqLine::new(Arc::new(LevelRecorder::default()), 0)),
            features: F_VERSION_1 | F_MULTIPORT,
        }
    }

    #[test]
    fn output_and_input() {
        let memory = memory();
        let printed = Arc::new(Mutex::new(Vec::new()));
        let out = printed.clone();
        let mut dev = Console::new(Arc::new(move |b: &[u8]| {
            out.lock().unwrap().extend_from_slice(b)
        }));
        let input = dev.input();
        assert_eq!(input.write(b"x"), 0, "nothing before the driver is ready");
        // Both queues share the test rings; only one is used at a time here.
        dev.activate(Activation {
            memory: memory.clone(),
            queues: vec![
                Queue::new(memory.clone(), config(8)),
                Queue::new(memory.clone(), config(8)),
            ],
            interrupt: Interrupt::new(IrqLine::new(Arc::new(LevelRecorder::default()), 0)),
            features: F_VERSION_1,
        });
        let mut driver = Driver::new(memory.clone(), 8);
        memory.write(DATA, b"login: ").unwrap();
        driver.offer(&[(DATA, 7, false)]);
        dev.notify(1);
        assert_eq!(&*printed.lock().unwrap(), b"login: ");
        assert_eq!(driver.take_used(), Some((0, 0)));

        let ready = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let counter = ready.clone();
        input.set_input_ready(Arc::new(move || {
            counter.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        }));
        driver.offer(&[(DATA + 0x100, 4, true)]);
        assert_eq!(input.write(b"root\n"), 4, "one 4-byte buffer posted");
        dev.notify(0);
        assert_eq!(
            ready.load(std::sync::atomic::Ordering::Relaxed),
            1,
            "ready once more buffers come"
        );
        dev.notify(0);
        assert_eq!(ready.load(std::sync::atomic::Ordering::Relaxed), 1);
        let mut got = [0; 4];
        memory.read(DATA + 0x100, &mut got).unwrap();
        assert_eq!(&got, b"root");
        assert_eq!(driver.take_used(), Some((1, 4)));
    }

    /// Drives the control handshake, then data both ways on port 1.
    #[test]
    fn multiport_control_handshake_and_data() {
        let memory = memory();
        let console_out = Arc::new(Mutex::new(Vec::new()));
        let agent_out = Arc::new(Mutex::new(Vec::new()));
        let events = Arc::new(Mutex::new(Vec::new()));

        let first = console_out.clone();
        let second = agent_out.clone();
        let seen = events.clone();
        let mut dev = Console::with_ports(vec![
            PortConfig::new(
                "console",
                Arc::new(move |b: &[u8]| first.lock().unwrap().extend_from_slice(b)),
            ),
            PortConfig {
                name: "agent".into(),
                output: Arc::new(move |b: &[u8]| second.lock().unwrap().extend_from_slice(b)),
                input_ready: None,
                state: Some(Arc::new(move |event| seen.lock().unwrap().push(event))),
            },
        ]);

        assert!(dev.features() & F_MULTIPORT != 0);
        assert_eq!(dev.queue_max_sizes().len(), 6, "port 0, control, port 1");
        let mut ports = [0u8; 4];
        dev.read_config(4, &mut ports);
        assert_eq!(u32::from_le_bytes(ports), 2);

        dev.activate(activated(&memory, 6));
        let mut control_rx = Driver::at(memory.clone(), rings(2));
        let mut control_tx = Driver::at(memory.clone(), rings(3));

        // Nothing before DEVICE_READY, even with a buffer posted.
        memory.write(memory_at(0), &[0u8; 64]).unwrap();
        control_rx.offer(&[(memory_at(0), 64, true)]);
        dev.notify(2);
        assert!(control_rx.take_used().is_none());

        // The driver says it is ready; two PORT_ADDs follow.
        let ready = [0xff, 0xff, 0xff, 0xff, 0, 0, 1, 0];
        memory.write(memory_at(0x200), &ready).unwrap();
        control_tx.offer(&[(memory_at(0x200), 8, false)]);
        dev.notify(3);
        assert_eq!(control_tx.take_used(), Some((0, 0)));

        assert_eq!(control_rx.take_used(), Some((0, 8)));
        let mut message = [0u8; 8];
        memory.read(memory_at(0), &mut message).unwrap();
        assert_eq!(message[0..4], 0u32.to_le_bytes());
        assert_eq!(message[4..6], EV_PORT_ADD.to_le_bytes());

        memory.write(memory_at(0x100), &[0u8; 64]).unwrap();
        control_rx.offer(&[(memory_at(0x100), 64, true)]);
        dev.notify(2);
        assert_eq!(control_rx.take_used(), Some((1, 8)));
        memory.read(memory_at(0x100), &mut message).unwrap();
        assert_eq!(message[0..4], 1u32.to_le_bytes());
        assert_eq!(message[4..6], EV_PORT_ADD.to_le_bytes());

        // The driver acknowledges port 1; its name and connection follow.
        let port_ready = [1, 0, 0, 0, 3, 0, 1, 0];
        memory.write(memory_at(0x300), &port_ready).unwrap();
        control_tx.offer(&[(memory_at(0x300), 8, false)]);
        dev.notify(3);
        assert_eq!(*events.lock().unwrap(), [PortEvent::Ready]);

        memory.write(memory_at(0x400), &[0u8; 64]).unwrap();
        control_rx.offer(&[(memory_at(0x400), 64, true)]);
        dev.notify(2);
        assert_eq!(control_rx.take_used(), Some((2, 13)));
        memory.read(memory_at(0x400), &mut message).unwrap();
        assert_eq!(message[4..6], EV_PORT_NAME.to_le_bytes());
        assert_eq!(u16::from_le_bytes([message[6], message[7]]), 5);
        let mut name = [0u8; 5];
        memory.read(memory_at(0x400) + 8, &mut name).unwrap();
        assert_eq!(&name, b"agent");

        // Then PORT_OPEN, which is what lets the driver write to the port.
        memory.write(memory_at(0x500), &[0u8; 64]).unwrap();
        control_rx.offer(&[(memory_at(0x500), 64, true)]);
        dev.notify(2);
        assert_eq!(control_rx.take_used(), Some((3, 8)));
        memory.read(memory_at(0x500), &mut message).unwrap();
        assert_eq!(message[4..6], EV_PORT_OPEN.to_le_bytes());
        assert_eq!(u16::from_le_bytes([message[6], message[7]]), 1);

        // Data on port 1, both ways.
        let agent = dev.port(1).expect("port 1");
        assert_eq!(agent.write(b"hi"), 0, "no buffers yet");
        let mut port_rx = Driver::at(memory.clone(), rings(4));
        memory.write(memory_at(0x600), &[0u8; 64]).unwrap();
        port_rx.offer(&[(memory_at(0x600), 64, true)]);
        dev.notify(4);
        assert_eq!(agent.write(b"hi"), 2);
        let mut got = [0u8; 2];
        memory.read(memory_at(0x600), &mut got).unwrap();
        assert_eq!(&got, b"hi");
        assert_eq!(port_rx.take_used(), Some((0, 2)));

        let mut port_tx = Driver::at(memory.clone(), rings(5));
        memory.write(memory_at(0x700), b"ls\n").unwrap();
        port_tx.offer(&[(memory_at(0x700), 3, false)]);
        dev.notify(5);
        assert_eq!(&*agent_out.lock().unwrap(), b"ls\n");
        assert_eq!(port_tx.take_used(), Some((0, 0)));

        // Opening and closing the port reaches the app.
        let open = [1, 0, 0, 0, 6, 0, 1, 0];
        memory.write(memory_at(0x800), &open).unwrap();
        control_tx.offer(&[(memory_at(0x800), 8, false)]);
        dev.notify(3);
        assert!(agent.is_open());
        let close = [1, 0, 0, 0, 6, 0, 0, 0];
        memory.write(memory_at(0x900), &close).unwrap();
        control_tx.offer(&[(memory_at(0x900), 8, false)]);
        dev.notify(3);
        assert!(!agent.is_open());
        assert_eq!(
            *events.lock().unwrap(),
            [PortEvent::Ready, PortEvent::Open, PortEvent::Closed]
        );

        // A reset tells the app and forgets the queues.
        dev.reset();
        assert_eq!(agent.write(b"x"), 0);
    }
}
