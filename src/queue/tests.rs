use super::*;

#[tokio::test]
async fn memory_queue_preserves_fifo_and_reports_full_and_closed() {
    let (queue, mut events) = in_memory(2.try_into().unwrap());
    let event = |sequence| {
        let mut event = Notification::example();
        event.id.sequence = sequence;
        Arc::new(event)
    };
    let first = event(0);
    let second = event(2);
    queue.publish(first.clone()).await.unwrap();
    queue.publish(second.clone()).await.unwrap();
    assert_eq!(queue.publish(event(3)).await, Err(PublishError::Full));
    assert!(Arc::ptr_eq(&first, &events.try_recv().unwrap()));
    assert!(Arc::ptr_eq(&second, &events.try_recv().unwrap()));
    assert!(events.try_recv().is_err());
    drop(events);
    assert_eq!(
        queue.publish(event(4)).await,
        Err(PublishError::Unavailable)
    );
}
