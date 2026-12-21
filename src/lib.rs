//! attos-services — supervision tree for actor-native OS services.
//!
//! A deterministic, tick-driven supervisor implementing the `one_for_one`
//! restart strategy with an OTP-style intensity/period restart window:
//!
//! * [`Supervisor::start_child`] registers a child from a [`ChildSpec`] and
//!   runs its start function; a failed start is rejected without registering.
//! * [`Supervisor::on_crash`] kills the named child and restarts *only* that
//!   child (`one_for_one`); siblings are never touched.
//! * If `intensity.max_restarts` restarts occur within `intensity.period`
//!   ticks, the supervisor enters [`SupervisorState::Throttled`] and further
//!   crashes leave children dead until the window drains.
//! * [`Supervisor::advance`] moves the deterministic clock forward, prunes
//!   expired restart records, and clears throttling once the window has room
//!   again (intensity reset).
//! * [`Supervisor::revive`] restarts a child left dead by throttling, counting
//!   toward the window like any other restart.
//!
//! Zero external dependencies; std only; time is caller-supplied ticks so all
//! behaviour is reproducible offline.

use std::collections::VecDeque;

/// Identifier of a supervised child.
pub type ChildId = u32;

/// Restart strategy for a child. Only `one_for_one` exists today; the enum is
/// the extension point for future strategies.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Restart {
    /// Restart only the failed child; siblings are unaffected.
    OneForOne,
}

/// Restart intensity: at most `max_restarts` restarts per `period` ticks.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Intensity {
    /// Maximum restarts allowed inside one period. `0` means any crash
    /// throttles the supervisor immediately.
    pub max_restarts: usize,
    /// Window length in ticks. Must be nonzero.
    pub period: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IntensityError {
    /// A zero-length window would never drain.
    ZeroPeriod,
}

impl Intensity {
    pub fn new(max_restarts: usize, period: u64) -> Result<Self, IntensityError> {
        if period == 0 {
            return Err(IntensityError::ZeroPeriod);
        }
        Ok(Self {
            max_restarts,
            period,
        })
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StartError {
    /// Another child with the same id is already registered.
    DuplicateId { id: ChildId },
    /// The child's start function failed; nothing was registered.
    StartFailed { id: ChildId },
}

/// A child description: identity, restart strategy, and a start function.
/// The start function is run at registration and again on every restart.
pub struct ChildSpec {
    pub id: ChildId,
    pub restart: Restart,
    pub start: Box<dyn Fn() -> Result<(), &'static str>>,
}

impl std::fmt::Debug for ChildSpec {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ChildSpec")
            .field("id", &self.id)
            .field("restart", &self.restart)
            .finish()
    }
}

impl ChildSpec {
    pub fn new(
        id: ChildId,
        restart: Restart,
        start: impl Fn() -> Result<(), &'static str> + 'static,
    ) -> Self {
        Self {
            id,
            restart,
            start: Box::new(start),
        }
    }
}

/// High-level state of the supervisor.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SupervisorState {
    /// Accepting restarts subject to the intensity window.
    Running,
    /// Restart storm exceeded intensity; crashes leave children dead.
    Throttled,
}

/// Result of [`Supervisor::on_crash`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CrashOutcome {
    /// The child was restarted; value is its new total restart count.
    Restarted { restarts: u64 },
    /// Intensity was exceeded (or the supervisor was already throttled):
    /// the child stays dead and no restart happened.
    Throttled,
    /// A restart was attempted but the child's start function failed;
    /// the child stays dead.
    RestartFailed,
    /// No child with that id is registered.
    UnknownChild { id: ChildId },
}

struct Child {
    id: ChildId,
    restart: Restart,
    start: Box<dyn Fn() -> Result<(), &'static str>>,
    alive: bool,
    restarts: u64,
}

impl std::fmt::Debug for Child {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Child")
            .field("id", &self.id)
            .field("restart", &self.restart)
            .field("alive", &self.alive)
            .field("restarts", &self.restarts)
            .finish()
    }
}

/// The supervision tree. Deterministic: all time is caller-supplied via
/// [`Supervisor::advance`].
#[derive(Debug)]
pub struct Supervisor {
    children: Vec<Child>,
    /// Tick of each restart that happened inside the current window.
    restart_ticks: VecDeque<u64>,
    intensity: Intensity,
    now: u64,
    state: SupervisorState,
}

impl Supervisor {
    pub fn new(intensity: Intensity) -> Self {
        Self {
            children: Vec::new(),
            restart_ticks: VecDeque::new(),
            intensity,
            now: 0,
            state: SupervisorState::Running,
        }
    }

    /// Register a child and run its start function.
    ///
    /// Fails with [`StartError::DuplicateId`] if the id is taken, or
    /// [`StartError::StartFailed`] if the start function fails (the child is
    /// then not registered at all).
    pub fn start_child(&mut self, spec: ChildSpec) -> Result<(), StartError> {
        if self.children.iter().any(|c| c.id == spec.id) {
            return Err(StartError::DuplicateId { id: spec.id });
        }
        let mut child = Child {
            id: spec.id,
            restart: spec.restart,
            start: spec.start,
            alive: false,
            restarts: 0,
        };
        (child.start)().map_err(|_| StartError::StartFailed { id: spec.id })?;
        child.alive = true;
        self.children.push(child);
        Ok(())
    }

    /// Kill the child `id` and apply the restart policy.
    ///
    /// `one_for_one`: only the crashed child is restarted; siblings are left
    /// alone. If the restart window already holds `max_restarts` records, the
    /// supervisor throttles and the child stays dead.
    pub fn on_crash(&mut self, id: ChildId) -> CrashOutcome {
        let idx = match self.children.iter().position(|c| c.id == id) {
            Some(i) => i,
            None => return CrashOutcome::UnknownChild { id },
        };
        self.children[idx].alive = false;
        if self.state == SupervisorState::Throttled {
            return CrashOutcome::Throttled;
        }
        self.prune_window();
        if self.restart_ticks.len() >= self.intensity.max_restarts {
            self.state = SupervisorState::Throttled;
            return CrashOutcome::Throttled;
        }
        self.restart_ticks.push_back(self.now);
        let child = &mut self.children[idx];
        match (child.start)() {
            Ok(()) => {
                child.alive = true;
                child.restarts += 1;
                CrashOutcome::Restarted {
                    restarts: child.restarts,
                }
            }
            Err(_) => CrashOutcome::RestartFailed,
        }
    }

    /// Restart a child that was left dead (by throttling or a failed
    /// restart). Counts toward the intensity window exactly like a crash
    /// restart; throttled supervisors reject the revive.
    pub fn revive(&mut self, id: ChildId) -> Result<(), CrashOutcome> {
        let idx = match self.children.iter().position(|c| c.id == id) {
            Some(i) => i,
            None => return Err(CrashOutcome::UnknownChild { id }),
        };
        if self.children[idx].alive {
            return Ok(());
        }
        if self.state == SupervisorState::Throttled {
            return Err(CrashOutcome::Throttled);
        }
        self.prune_window();
        if self.restart_ticks.len() >= self.intensity.max_restarts {
            self.state = SupervisorState::Throttled;
            return Err(CrashOutcome::Throttled);
        }
        self.restart_ticks.push_back(self.now);
        let child = &mut self.children[idx];
        match (child.start)() {
            Ok(()) => {
                child.alive = true;
                child.restarts += 1;
                Ok(())
            }
            Err(_) => Err(CrashOutcome::RestartFailed),
        }
    }

    /// Advance the deterministic clock by `ticks`, drain expired restart
    /// records from the window, and clear throttling once the window has room
    /// again (intensity reset).
    pub fn advance(&mut self, ticks: u64) {
        self.now = self.now.saturating_add(ticks);
        self.prune_window();
        if self.state == SupervisorState::Throttled
            && self.restart_ticks.len() < self.intensity.max_restarts
        {
            self.state = SupervisorState::Running;
        }
    }

    /// Drop restart records that fell out of the current window: a record at
    /// tick `t` is expired once `now - t >= period`.
    fn prune_window(&mut self) {
        while self
            .restart_ticks
            .front()
            .is_some_and(|t| self.now.saturating_sub(*t) >= self.intensity.period)
        {
            self.restart_ticks.pop_front();
        }
    }

    pub fn state(&self) -> SupervisorState {
        self.state
    }

    pub fn now(&self) -> u64 {
        self.now
    }

    pub fn intensity(&self) -> Intensity {
        self.intensity
    }

    /// Restarts currently counted inside the window.
    pub fn restarts_in_window(&self) -> usize {
        self.restart_ticks.len()
    }

    /// Whether the child is alive.
    pub fn is_alive(&self, id: ChildId) -> Option<bool> {
        self.children.iter().find(|c| c.id == id).map(|c| c.alive)
    }

    /// Total restarts of the child since registration.
    pub fn restart_count(&self, id: ChildId) -> Option<u64> {
        self.children.iter().find(|c| c.id == id).map(|c| c.restarts)
    }

    /// Registered child ids in registration order.
    pub fn child_ids(&self) -> Vec<ChildId> {
        self.children.iter().map(|c| c.id).collect()
    }

    pub fn child_count(&self) -> usize {
        self.children.len()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ok_child(id: ChildId) -> ChildSpec {
        ChildSpec::new(id, Restart::OneForOne, || Ok(()))
    }

    fn supervisor(max: usize, period: u64) -> Supervisor {
        Supervisor::new(Intensity::new(max, period).unwrap())
    }

    #[test]
    fn intensity_rejects_zero_period() {
        assert_eq!(Intensity::new(3, 0), Err(IntensityError::ZeroPeriod));
        assert!(Intensity::new(0, 1).is_ok());
    }

    #[test]
    fn start_child_registers_and_detects_duplicates() {
        let mut s = supervisor(3, 10);
        assert_eq!(s.start_child(ok_child(1)), Ok(()));
        assert_eq!(
            s.start_child(ok_child(1)),
            Err(StartError::DuplicateId { id: 1 })
        );
        assert_eq!(s.start_child(ok_child(2)), Ok(()));
        assert_eq!(s.child_ids(), vec![1, 2]);
        assert_eq!(s.child_count(), 2);
    }

    #[test]
    fn failed_start_is_not_registered() {
        let mut s = supervisor(3, 10);
        let spec = ChildSpec::new(7, Restart::OneForOne, || Err("no device"));
        assert_eq!(s.start_child(spec), Err(StartError::StartFailed { id: 7 }));
        assert_eq!(s.child_count(), 0);
        assert_eq!(s.is_alive(7), None);
    }

    #[test]
    fn crash_restarts_only_that_child() {
        let mut s = supervisor(3, 10);
        s.start_child(ok_child(1)).unwrap();
        s.start_child(ok_child(2)).unwrap();
        let outcome = s.on_crash(1);
        assert_eq!(outcome, CrashOutcome::Restarted { restarts: 1 });
        assert_eq!(s.is_alive(1), Some(true));
        assert_eq!(s.is_alive(2), Some(true)); // sibling untouched
        assert_eq!(s.restart_count(1), Some(1));
        assert_eq!(s.restart_count(2), Some(0));
    }

    #[test]
    fn crash_of_unknown_child_is_reported() {
        let mut s = supervisor(3, 10);
        assert_eq!(s.on_crash(42), CrashOutcome::UnknownChild { id: 42 });
    }

    #[test]
    fn restart_storm_throttles_supervisor() {
        let mut s = supervisor(2, 100); // max 2 restarts per 100 ticks
        s.start_child(ok_child(1)).unwrap();
        assert_eq!(s.on_crash(1), CrashOutcome::Restarted { restarts: 1 });
        assert_eq!(s.on_crash(1), CrashOutcome::Restarted { restarts: 2 });
        assert_eq!(s.restarts_in_window(), 2);
        // Third restart inside the window exceeds intensity.
        assert_eq!(s.on_crash(1), CrashOutcome::Throttled);
        assert_eq!(s.state(), SupervisorState::Throttled);
        assert_eq!(s.is_alive(1), Some(false));
        // Further crashes while throttled change nothing.
        assert_eq!(s.on_crash(1), CrashOutcome::Throttled);
        assert_eq!(s.restart_count(1), Some(2));
    }

    #[test]
    fn intensity_resets_after_window_drains() {
        let mut s = supervisor(2, 100);
        s.start_child(ok_child(1)).unwrap();
        s.on_crash(1);
        s.on_crash(1);
        assert_eq!(s.on_crash(1), CrashOutcome::Throttled);
        assert_eq!(s.state(), SupervisorState::Throttled);
        // Advance past every restart's record: both happened at tick 0 and
        // the window is 100 ticks, so the whole window drains.
        s.advance(100);
        assert_eq!(s.restarts_in_window(), 0);
        assert_eq!(s.state(), SupervisorState::Running);
        // The dead child can be revived and counts toward the window.
        assert_eq!(s.revive(1), Ok(()));
        assert_eq!(s.is_alive(1), Some(true));
        assert_eq!(s.restart_count(1), Some(3));
        // Storm again: two more restarts fill the window, third throttles.
        assert_eq!(s.on_crash(1), CrashOutcome::Restarted { restarts: 4 });
        assert_eq!(s.on_crash(1), CrashOutcome::Throttled);
        assert_eq!(s.state(), SupervisorState::Throttled);
    }

    #[test]
    fn revive_alive_child_is_noop_and_unknown_child_errors() {
        let mut s = supervisor(3, 10);
        s.start_child(ok_child(1)).unwrap();
        assert_eq!(s.revive(1), Ok(()));
        assert_eq!(s.restart_count(1), Some(0));
        assert_eq!(s.revive(9), Err(CrashOutcome::UnknownChild { id: 9 }));
    }

    #[test]
    fn restart_failure_keeps_child_dead() {
        let attempts = std::cell::Cell::new(0u32);
        let spec = ChildSpec::new(1, Restart::OneForOne, move || {
            attempts.set(attempts.get() + 1);
            if attempts.get() == 1 {
                Ok(())
            } else {
                Err("boot loop")
            }
        });
        let mut s = supervisor(5, 100);
        s.start_child(spec).unwrap();
        assert_eq!(s.on_crash(1), CrashOutcome::RestartFailed);
        assert_eq!(s.is_alive(1), Some(false));
        assert_eq!(s.restart_count(1), Some(0)); // failed restart not counted
    }

    #[test]
    fn zero_intensity_throttles_on_first_crash() {
        let mut s = supervisor(0, 50);
        s.start_child(ok_child(1)).unwrap();
        assert_eq!(s.on_crash(1), CrashOutcome::Throttled);
        assert_eq!(s.state(), SupervisorState::Throttled);
    }
}