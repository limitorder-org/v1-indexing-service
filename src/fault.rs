//! Test-only hooks that kill the process at named points (ACCEPTANCE.md 1). In a build with the `fault-injection`
//! feature, `OLOBOOK_FAULT=<point>` aborts the process the first time it arrives at `<point>`, and `<point>:<n>` at
//! its n-th arrival. The points are `after_commit_before_publish` (SYNC.md 6.2, 6.3: after a batch's or a rollback's
//! `COMMIT` returned, before its publish), `before_commit` (the commit never lands), `after_import` (STATE.md 8.3 step
//! 5), `export_after_upload` (STATE.md 8.2, between steps 3 and 4) and `applied_block` (each block applied, for the
//! kill at every boundary of ACCEPTANCE.md 2's invariances). With `OLOBOOK_FAULT_ARMED=<file>` as well, arrivals count
//! only once `<file>` exists, so a script can let a process run and arm the fault at the moment its scenario needs.
//! A build without the feature has none: `fault!` expands to nothing, and no point's name is in the binary
//! (CONTRIBUTING.md R33).

/// Arrives at a fault point (a string literal): aborts the process when `OLOBOOK_FAULT` names it; nothing in a build
/// without `fault-injection`.
#[macro_export]
macro_rules! fault {
    ($point:literal) => {
        #[cfg(feature = "fault-injection")]
        $crate::fault::arrive($point);
    };
}

#[cfg(feature = "fault-injection")]
static ARRIVALS: std::sync::Mutex<Option<std::collections::BTreeMap<String, u64>>> =
    std::sync::Mutex::new(None);

/// Counts an arrival at `point` and aborts the process when `OLOBOOK_FAULT` names it at this arrival.
#[cfg(feature = "fault-injection")]
pub fn arrive(point: &str) {
    let Ok(fault) = std::env::var("OLOBOOK_FAULT") else {
        return;
    };
    let (name, at) = match fault.split_once(':') {
        Some((name, n)) => (name.to_owned(), n.parse::<u64>().unwrap_or(1)),
        None => (fault, 1),
    };
    if name != point {
        return;
    }
    if let Ok(armed) = std::env::var("OLOBOOK_FAULT_ARMED")
        && !std::path::Path::new(&armed).exists()
    {
        return;
    }
    let mut arrivals = ARRIVALS
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let count = arrivals
        .get_or_insert_with(Default::default)
        .entry(name)
        .or_insert(0);
    // one per arrival, far below u64::MAX
    *count = count.saturating_add(1);
    if *count == at {
        tracing::error!(point, at, "fault injected: aborting");
        std::process::abort();
    }
}
