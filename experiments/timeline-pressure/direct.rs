use serde::Serialize;
use std::{
    ffi::{CStr, c_char},
    path::Path,
    time::Duration,
};
use tracing_lance_reader::{Mode, Reader, Start, Step, TraceRow};
use uuid::Uuid;
#[derive(Serialize)]
struct Frame<'a> {
    generation: String,
    segment: u64,
    ordinal: u64,
    after: String,
    row: &'a TraceRow,
}
// Called synchronously by the SQLite-owning Python thread. Return only after all
// callbacks finish, or if the callback explicitly abandons the scan. No queue.
#[unsafe(no_mangle)]
unsafe extern "C" fn replay(root: *const c_char, generation: *const c_char, token: *const c_char, accept: extern "C" fn(*const u8, usize) -> i32) -> i32 {
    let arg = |p| unsafe { CStr::from_ptr(p) }.to_str().unwrap();
    let start = if token.is_null() {
        Start::Beginning
    } else {
        Start::After(arg(token).parse().unwrap())
    };
    let mut reader = Reader::open(Path::new(arg(root)), Uuid::parse_str(arg(generation)).unwrap(), start, Mode::Once).unwrap();
    let mut busy = 0;
    loop {
        match reader.poll().unwrap() {
            Step::Rows(rows) => {
                busy = 0;
                eprintln!("PAGE {} {} count={}", rows[0].ordinal(), rows.last().unwrap().ordinal(), rows.len());
                for record in rows {
                    let mut frame = serde_json::to_vec(&Frame {
                        generation: record.generation().to_string(),
                        segment: record.segment,
                        ordinal: record.ordinal(),
                        after: record.token().to_string(),
                        row: &record.row,
                    })
                    .unwrap();
                    frame.push(b'\n');
                    if accept(frame.as_ptr(), frame.len()) != 0 {
                        eprintln!("ABANDON at {}", record.ordinal());
                        return 1;
                    }
                }
            }
            Step::Progress => busy = 0,
            Step::Contended => {
                busy += 1;
                assert!(busy < 8);
                std::thread::sleep(Duration::from_millis(250));
            }
            Step::Done(n) => {
                eprintln!("DONE {n}");
                return 0;
            }
            Step::AtTip(_) => unreachable!(),
        }
    }
}
