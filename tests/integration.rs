//! Integration tests for the public supervision API: a small service tree
//! where one service crashes repeatedly (storm), gets throttled, and recovers
//! after the intensity window drains.

use attos_services::{
    ChildId, ChildSpec, CrashOutcome, Intensity, Restart, StartError, Supervisor,
    SupervisorState,
};

/// A fake service whose start fails for the first `failures_left` calls.
/// The counter is moved into the closure so the spec is `'static`.
struct FakeService {
    id: ChildId,
    failures_left: u32,
}

impl FakeService {
    fn spec(&mut self) -> ChildSpec {
        let remaining = std::cell::Cell::new(self.failures_left);
        self.failures_left = 0;
        ChildSpec::new(self.id, Restart::OneForOne, move || {
            if remaining.get() > 0 {
                remaining.set(remaining.get() - 1);
                Err("cold boot")
            } else {
                Ok(())
            }
        })
    }
}

fn build_supervisor() -> Supervisor {
    let mut s = Supervisor::new(Intensity::new(2, 50).unwrap());
    s.start_child(ChildSpec::new(1, Restart::OneForOne, || Ok(())))
        .unwrap();
    s.start_child(ChildSpec::new(2, Restart::OneForOne, || Ok(())))
        .unwrap();
    s.start_child(ChildSpec::new(3, Restart::OneForOne, || Ok(())))
        .unwrap();
    s
}

#[test]
fn one_for_one_leaves_siblings_running() {
    let mut s = build_supervisor();
    assert_eq!(s.on_crash(2), CrashOutcome::Restarted { restarts: 1 });
    assert_eq!(s.is_alive(1), Some(true));
    assert_eq!(s.is_alive(2), Some(true));
    assert_eq!(s.is_alive(3), Some(true));
    assert_eq!(s.restart_count(2), Some(1));
    assert_eq!(s.restart_count(1), Some(0));
    assert_eq!(s.restart_count(3), Some(0));
}

#[test]
fn restart_storm_then_reset_end_to_end() {
    let mut s = build_supervisor();

    // Two restarts inside the window: allowed.
    assert_eq!(s.on_crash(1), CrashOutcome::Restarted { restarts: 1 });
    assert_eq!(s.on_crash(1), CrashOutcome::Restarted { restarts: 2 });

    // Storm: third restart inside the window throttles the supervisor.
    assert_eq!(s.on_crash(1), CrashOutcome::Throttled);
    assert_eq!(s.state(), SupervisorState::Throttled);
    assert_eq!(s.is_alive(1), Some(false));
    assert_eq!(s.is_alive(2), Some(true)); // siblings unaffected

    // Time passes: the window drains and throttling clears.
    s.advance(50);
    assert_eq!(s.state(), SupervisorState::Running);
    assert_eq!(s.restarts_in_window(), 0);

    // The dead child revives and counts toward the fresh window.
    assert_eq!(s.revive(1), Ok(()));
    assert_eq!(s.is_alive(1), Some(true));
    assert_eq!(s.restart_count(1), Some(3));

    // Storm again inside the new window.
    assert_eq!(s.on_crash(1), CrashOutcome::Restarted { restarts: 4 });
    assert_eq!(s.on_crash(1), CrashOutcome::Throttled);
    assert_eq!(s.state(), SupervisorState::Throttled);
}

#[test]
fn partially_failing_service_recovers() {
    let mut svc = FakeService {
        id: 9,
        failures_left: 2,
    };
    let mut s = Supervisor::new(Intensity::new(5, 100).unwrap());
    // First start fails: nothing registered.
    assert_eq!(
        s.start_child(svc.spec()),
        Err(StartError::StartFailed { id: 9 })
    );
    // Second start succeeds.
    assert_eq!(s.start_child(svc.spec()), Ok(()));
    assert_eq!(s.is_alive(9), Some(true));
    // Crash restart succeeds (failures already drained).
    assert_eq!(s.on_crash(9), CrashOutcome::Restarted { restarts: 1 });
}

#[test]
fn duplicate_and_unknown_ids_are_rejected() {
    let mut s = Supervisor::new(Intensity::new(1, 10).unwrap());
    assert_eq!(s.start_child(ok(1)), Ok(()));
    assert_eq!(s.start_child(ok(1)), Err(StartError::DuplicateId { id: 1 }));
    assert_eq!(s.on_crash(77), CrashOutcome::UnknownChild { id: 77 });
    assert_eq!(s.revive(77), Err(CrashOutcome::UnknownChild { id: 77 }));
    assert_eq!(s.child_ids(), vec![1]);
}

#[test]
fn restart_counts_accumulate_across_storms() {
    let mut s = Supervisor::new(Intensity::new(1, 10).unwrap());
    s.start_child(ok(1)).unwrap();
    assert_eq!(s.on_crash(1), CrashOutcome::Restarted { restarts: 1 });
    assert_eq!(s.on_crash(1), CrashOutcome::Throttled);
    s.advance(10); // drain
    assert_eq!(s.revive(1), Ok(()));
    assert_eq!(s.restart_count(1), Some(2));
    s.advance(10); // drain again
    // Child is alive after the revive; a crash now restarts and counts.
    assert_eq!(s.on_crash(1), CrashOutcome::Restarted { restarts: 3 });
    assert_eq!(s.restart_count(1), Some(3));
}

fn ok(id: ChildId) -> ChildSpec {
    ChildSpec::new(id, Restart::OneForOne, || Ok(()))
}