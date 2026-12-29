use super::*;

#[test]
fn push_pop() {
    let q = AsymQueue::new(3, 0, None);

    q.try_reserve(Prio::Normal).unwrap().push(1);
    q.try_reserve(Prio::Normal).unwrap().push(2);
    q.try_reserve(Prio::Normal).unwrap().push(3);

    assert_eq!(q.try_pop().map(|(_guard, item)| item), Some(1));
    assert_eq!(q.try_pop().map(|(_guard, item)| item), Some(2));
    assert_eq!(q.try_pop().map(|(_guard, item)| item), Some(3));
}

#[test]
fn push_pop_prio() {
    let q = AsymQueue::new(3, 3, None);

    q.try_reserve(Prio::Normal).unwrap().push(1);
    q.try_reserve(Prio::Preempt).unwrap().push(2);
    q.try_reserve(Prio::Normal).unwrap().push(3);

    assert_eq!(q.try_pop().map(|(_guard, item)| item), Some(2));
    assert_eq!(q.try_pop().map(|(_guard, item)| item), Some(1));
    assert_eq!(q.try_pop().map(|(_guard, item)| item), Some(3));
}

#[test]
fn push_pop_emplace() {
    let q = AsymQueue::new(3, 3, None);

    q.try_reserve(Prio::Normal).unwrap().push(1);
    q.try_reserve(Prio::Normal).unwrap().push(2);

    let (guard, item) = q.try_pop().unwrap();
    assert_eq!(item, 1);
    guard.emplace(item);

    q.try_reserve(Prio::Normal).unwrap().push(3);

    assert_eq!(q.try_pop().map(|(_guard, item)| item), Some(1));
    assert_eq!(q.try_pop().map(|(_guard, item)| item), Some(2));
    assert_eq!(q.try_pop().map(|(_guard, item)| item), Some(3));
}

#[test]
fn push_pop_emplace_prio() {
    let q = AsymQueue::new(3, 3, None);

    q.try_reserve(Prio::Normal).unwrap().push(1);
    q.try_reserve(Prio::Normal).unwrap().push(2);

    let (guard, item) = q.try_pop().unwrap();
    assert_eq!(item, 1);
    guard.emplace(item);

    q.try_reserve(Prio::Preempt).unwrap().push(3);

    assert_eq!(q.try_pop().map(|(_guard, item)| item), Some(3));
    assert_eq!(q.try_pop().map(|(_guard, item)| item), Some(1));
    assert_eq!(q.try_pop().map(|(_guard, item)| item), Some(2));
}

#[test]
fn emplace_keeps_place() {
    let q = AsymQueue::new(1, 1, None);

    q.try_reserve(Prio::Normal).unwrap().push(1);

    let (guard, item) = q.try_pop().unwrap();
    assert_eq!(item, 1);
    guard.emplace(item);

    let res_fail = q.try_reserve(Prio::Normal);
    assert!(res_fail.is_err());
    assert_eq!(res_fail.err().unwrap(), TryReserveError::Full);

    assert_eq!(q.try_pop().map(|(_guard, item)| item), Some(1));
    assert!(q.try_reserve(Prio::Normal).is_ok());
}
