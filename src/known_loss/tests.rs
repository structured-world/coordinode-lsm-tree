use super::KnownLoss;
use alloc::sync::Arc;

/// A search that began before the content was put back may have read the damage
/// that is gone, so what it found is not kept; one begun after is.
#[cfg(feature = "std")]
#[test]
fn keep_after_forget_takes_only_a_search_begun_since() {
    let known = KnownLoss::default();
    let before = known.begin_search();
    assert!(!known.forget(), "nothing was known");
    assert!(!known.keep(Some(Arc::new(1)), before));
    assert!(known.get().is_none());

    let since = known.begin_search();
    assert!(known.keep(Some(Arc::new(2)), since));
    assert_eq!(known.get().as_deref(), Some(&2));
    assert!(known.forget());
    assert!(known.get().is_none());
}

/// A search that finds nothing replaces what an earlier one found.
#[test]
fn keep_of_an_empty_search_replaces_the_earlier_one() {
    let known = KnownLoss::default();
    assert!(known.keep(Some(Arc::new(1)), known.begin_search()));
    assert!(known.keep(None, known.begin_search()));
    assert!(known.get().is_none());
}
