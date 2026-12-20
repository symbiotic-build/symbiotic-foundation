//! Process-wide crash protection, established before any secret reads.
fn core_limit_protected(limit: &libc::rlimit) -> bool {
    (limit.rlim_cur, limit.rlim_max) == (0, 0)
        || (cfg!(target_os = "linux") && inherited_core_limit(limit))
}

fn inherited_core_limit(limit: &libc::rlimit) -> bool {
    (limit.rlim_cur, limit.rlim_max) == (1, 1)
}

fn read_core_limit() -> std::io::Result<libc::rlimit> {
    let mut limit = libc::rlimit {
        rlim_cur: 0,
        rlim_max: 0,
    };
    // SAFETY: getrlimit writes the initialized struct and retains no pointer.
    if unsafe { libc::getrlimit(libc::RLIMIT_CORE, &mut limit) } != 0 {
        return Err(std::io::Error::last_os_error());
    }
    Ok(limit)
}

#[cfg(target_os = "linux")]
fn dumpability_clear() -> std::io::Result<bool> {
    // SAFETY: PR_GET_DUMPABLE accepts only integer arguments.
    let dumpable = unsafe { libc::prctl(libc::PR_GET_DUMPABLE, 0, 0, 0, 0) };
    if dumpable < 0 {
        return Err(std::io::Error::last_os_error());
    }
    Ok(dumpable == 0)
}

/// Disable core dumps and Linux dumpability before reading configuration or secrets.
/// An OS refusal aborts startup unless Linux confirms the narrow inherited core limit.
/// This protection applies to the whole process.
pub fn protect_process() -> std::io::Result<()> {
    // Linux piped core collectors ignore RLIMIT_CORE. Disable dumpability as well,
    // before reading configuration or secrets; failure refuses startup.
    #[cfg(target_os = "linux")]
    // SAFETY: PR_SET_DUMPABLE accepts an integer and retains no pointers.
    if unsafe {
        libc::prctl(
            libc::PR_SET_DUMPABLE,
            0 as libc::c_ulong,
            0 as libc::c_ulong,
            0 as libc::c_ulong,
            0 as libc::c_ulong,
        )
    } != 0
    {
        return Err(std::io::Error::last_os_error());
    }
    // Retain the portable resource-limit protection on every supported Unix host.
    let limit = libc::rlimit {
        rlim_cur: 0,
        rlim_max: 0,
    };
    // SAFETY: setrlimit reads the initialized rlimit and retains no pointer.
    if unsafe { libc::setrlimit(libc::RLIMIT_CORE, &limit) } != 0 {
        let error = std::io::Error::last_os_error();
        #[cfg(target_os = "linux")]
        if error.raw_os_error() == Some(libc::EPERM) {
            let actual = read_core_limit()?;
            if inherited_core_limit(&actual) && dumpability_clear()? {
                return Ok(());
            }
        }
        return Err(error);
    }
    Ok(())
}

/// Check the OS state rather than retaining a second protection flag.
pub(crate) fn require_protection() -> std::io::Result<()> {
    let limit = read_core_limit()?;
    #[cfg(target_os = "linux")]
    {
        if !dumpability_clear()? {
            return Err(std::io::Error::from(std::io::ErrorKind::PermissionDenied));
        }
    }
    if core_limit_protected(&limit) {
        Ok(())
    } else {
        Err(std::io::Error::from(std::io::ErrorKind::PermissionDenied))
    }
}

#[cfg(test)]
mod tests {
    use std::process::Command;

    #[test]
    fn core_limit_boundaries() {
        for (current, maximum) in [(0, 0), (1, 1), (0, 1), (1, 2), (2, 2)] {
            let limit = libc::rlimit {
                rlim_cur: current,
                rlim_max: maximum,
            };
            assert_eq!(
                super::core_limit_protected(&limit),
                (current, maximum) == (0, 0)
                    || (cfg!(target_os = "linux") && (current, maximum) == (1, 1))
            );
            assert_eq!(
                super::inherited_core_limit(&limit),
                (current, maximum) == (1, 1)
            );
        }
    }

    #[test]
    fn guard_child() {
        let Ok(_) = std::env::var("PROTECTION_TEST_MODE") else {
            return;
        };
        let result = super::protect_process();
        result.unwrap();
        let mut limit = libc::rlimit {
            rlim_cur: 1,
            rlim_max: 1,
        };
        // SAFETY: getrlimit writes the initialized struct and retains no pointer.
        assert_eq!(unsafe { libc::getrlimit(libc::RLIMIT_CORE, &mut limit) }, 0);
        assert!(super::core_limit_protected(&limit));
        #[cfg(not(target_os = "linux"))]
        assert_eq!((limit.rlim_cur, limit.rlim_max), (0, 0));
        #[cfg(target_os = "linux")]
        // SAFETY: PR_GET_DUMPABLE accepts only integer arguments.
        assert_eq!(
            unsafe {
                libc::prctl(
                    libc::PR_GET_DUMPABLE,
                    0 as libc::c_ulong,
                    0 as libc::c_ulong,
                    0 as libc::c_ulong,
                    0 as libc::c_ulong,
                )
            },
            0
        );
    }

    fn child() -> Command {
        let mut child = Command::new(std::env::current_exe().unwrap());
        child.args([
            "--exact",
            "process_security::tests::guard_child",
            "--nocapture",
        ]);
        child
    }

    #[test]
    fn protection_is_applied_in_a_real_process() {
        assert!(
            child()
                .env("PROTECTION_TEST_MODE", "protected")
                .status()
                .unwrap()
                .success()
        );
    }
}
