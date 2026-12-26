//! For tests that start a program they have just written.

use std::{path::Path, process::Command};

/// Make the file `path` executable, as a copy that another process wrote.
///
/// Linux refuses to start a file that a process holds open for writing ("Text file busy"). Tests run in one process:
/// while one writes its program, another may start its own, and the new child keeps the open file until it runs.
pub(crate) fn make_program(path: &Path) {
    let copy = r#"cp "$0" "$0.new" && chmod 755 "$0.new" && mv "$0.new" "$0""#;
    let done = Command::new("/bin/sh")
        .args(["-c", copy])
        .arg(path)
        .status();
    assert!(done.unwrap().success());
}
