package org.janobaf2;

import lombok.extern.java.Log;

import java.util.LinkedList;
import java.util.List;

@Log
public class ReactiveStream <T>{
    private final List<Subscriber> subscribers = new LinkedList<>();

    public ReactiveStream<T> subscribe(Subscriber subscriber) {
        subscribers.add(subscriber);
        log.info("[Subscribe] " + subscriber.getName());
        return this;
    }

    public void unSubscribe(Subscriber subscriber) {
        subscribers.remove(subscriber);
        log.info("[Unsubscribe] " + subscriber.getName());
    }

    public void emit (T value)
    {
        subscribers.forEach(subscriber -> {
            log.info("[Emit] " + value + " to " + subscriber.getName());
            subscriber.onNext(value);
        });
    }
}
