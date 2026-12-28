use super::*;

#[test]
fn push_pop() {
    let q = AsymQueue::new(3, 0, None);

    q.try_push(Prio::Normal, 1).unwrap();
    q.try_push(Prio::Normal, 2).unwrap();
    q.try_push(Prio::Normal, 3).unwrap();

    assert_eq!(q.try_pop().map(|(_guard, item)| item), Some(1));
    assert_eq!(q.try_pop().map(|(_guard, item)| item), Some(2));
    assert_eq!(q.try_pop().map(|(_guard, item)| item), Some(3));
}

#[test]
fn push_pop_prio() {
    let q = AsymQueue::new(3, 3, None);

    q.try_push(Prio::Normal, 1).unwrap();
    q.try_push(Prio::Preempt, 2).unwrap();
    q.try_push(Prio::Normal, 3).unwrap();

    assert_eq!(q.try_pop().map(|(_guard, item)| item), Some(2));
    assert_eq!(q.try_pop().map(|(_guard, item)| item), Some(1));
    assert_eq!(q.try_pop().map(|(_guard, item)| item), Some(3));
}

#[test]
fn push_pop_emplace() {
    let q = AsymQueue::new(3, 3, None);

    q.try_push(Prio::Normal, 1).unwrap();
    q.try_push(Prio::Normal, 2).unwrap();

    let (guard, item) = q.try_pop().unwrap();
    assert_eq!(item, 1);
    guard.emplace(item);

    q.try_push(Prio::Normal, 3).unwrap();

    assert_eq!(q.try_pop().map(|(_guard, item)| item), Some(1));
    assert_eq!(q.try_pop().map(|(_guard, item)| item), Some(2));
    assert_eq!(q.try_pop().map(|(_guard, item)| item), Some(3));
}

#[test]
fn push_pop_emplace_prio() {
    let q = AsymQueue::new(3, 3, None);

    q.try_push(Prio::Normal, 1).unwrap();
    q.try_push(Prio::Normal, 2).unwrap();

    let (guard, item) = q.try_pop().unwrap();
    assert_eq!(item, 1);
    guard.emplace(item);

    q.try_push(Prio::Preempt, 3).unwrap();

    assert_eq!(q.try_pop().map(|(_guard, item)| item), Some(3));
    assert_eq!(q.try_pop().map(|(_guard, item)| item), Some(1));
    assert_eq!(q.try_pop().map(|(_guard, item)| item), Some(2));
}

#[test]
fn emplace_keeps_place() {
    let q = AsymQueue::new(1, 1, None);

    q.try_push(Prio::Normal, 1).unwrap();

    let (guard, item) = q.try_pop().unwrap();
    assert_eq!(item, 1);
    guard.emplace(item);

    assert_eq!(q.try_push(Prio::Normal, 2), Err(TryPushError::Full(2)));

    assert_eq!(q.try_pop().map(|(_guard, item)| item), Some(1));
    assert_eq!(q.try_push(Prio::Normal, 2), Ok(()));
}
