use super::{DEADLINE, PATH, ROLE, SOURCE};
use std::{
    env,
    io::{self, BufRead, BufReader, Stdin, Write},
    os::unix::process::ExitStatusExt,
    path::Path,
    process::{Child, ChildStdin, Command, Stdio},
    sync::mpsc::{self, Receiver},
    thread,
};
use tracing_lance::SourceId;

const FRAME: &str = "!native-fixture ";

pub(super) struct Gate(Stdin);

impl Gate {
    pub(super) fn new() -> Self {
        Self(io::stdin())
    }

    pub(super) fn expect(&mut self, expected: &str) {
        assert_eq!(self.read(), expected);
    }

    pub(super) fn read(&mut self) -> String {
        let mut line = String::new();
        // The supervisor bounds the corresponding reply and kills/reaps the
        // child on unwind. On supervisor exit the input pipe also closes.
        assert_ne!(self.0.read_line(&mut line).unwrap(), 0, "EOF waiting for gate");
        line.trim_end().to_owned()
    }
}

pub(super) fn reply(kind: &str, value: &str) {
    let mut out = io::stdout().lock();
    writeln!(out, "{FRAME}{kind} {value}").unwrap();
    out.flush().unwrap();
}

pub(super) struct ChildRole {
    role: &'static str,
    child: Child,
    input: ChildStdin,
    output: Receiver<String>,
}

impl ChildRole {
    pub(super) fn spawn(role: &'static str, path: &Path, source: SourceId) -> Self {
        let mut child = Command::new(env::current_exe().unwrap())
            .args(["--ignored", "--nocapture", "--exact", "native_process_child"])
            .env(ROLE, role)
            .env(PATH, path)
            .env(SOURCE, source.to_string())
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::inherit())
            .spawn()
            .unwrap_or_else(|err| panic!("exec {role}: {err}"));
        let input = child.stdin.take().unwrap();
        let stdout = child.stdout.take().unwrap();
        let (tx, output) = mpsc::channel();
        // libtest's stdout is not the protocol. Only accept framed replies and
        // keep stderr inherited so a child's assertion failures are visible.
        thread::spawn(move || {
            for line in BufReader::new(stdout).lines() {
                let line = line.unwrap();
                if let Some((_, frame)) = line.split_once(FRAME)
                    && tx.send(frame.to_owned()).is_err()
                {
                    return;
                }
            }
        });
        Self { role, child, input, output }
    }

    pub(super) fn send(&mut self, gate: &str) {
        writeln!(self.input, "{gate}").unwrap_or_else(|err| panic!("{} gate {gate:?}: {err}", self.role));
        self.input.flush().unwrap();
    }

    pub(super) fn receive(&self, kind: &str) -> String {
        let line = self
            .output
            .recv_timeout(DEADLINE)
            .unwrap_or_else(|err| panic!("{} awaiting {kind:?}: {err}", self.role));
        let (actual, value) = line.split_once(' ').unwrap();
        assert_eq!(actual, kind, "{} replied {line:?}", self.role);
        value.to_owned()
    }

    pub(super) fn expect(&self, kind: &str, value: &str) {
        assert_eq!(self.receive(kind), value, "{} reply {kind}", self.role);
    }

    pub(super) fn assert_live(&mut self) {
        assert_eq!(self.child.try_wait().unwrap(), None, "{} exited too early", self.role);
    }

    pub(super) fn pid(&self) -> u32 {
        self.child.id()
    }

    pub(super) fn kill(mut self) {
        self.assert_live();
        self.child.kill().unwrap();
        assert_eq!(self.child.wait().unwrap().signal(), Some(9), "{} must die without shutdown", self.role);
    }

    pub(super) fn finish(mut self) {
        self.expect("done", "");
        // The child doesn't close stdout early or pass it to descendants. An
        // EOF here bounds termination even if libtest itself were to get stuck.
        assert_eq!(
            self.output.recv_timeout(DEADLINE),
            Err(mpsc::RecvTimeoutError::Disconnected),
            "{} did not exit",
            self.role
        );
        assert!(self.child.wait().unwrap().success(), "{} failed", self.role);
    }
}

impl Drop for ChildRole {
    fn drop(&mut self) {
        if matches!(self.child.try_wait(), Ok(None)) {
            let _ = self.child.kill();
            let _ = self.child.wait();
        }
    }
}
