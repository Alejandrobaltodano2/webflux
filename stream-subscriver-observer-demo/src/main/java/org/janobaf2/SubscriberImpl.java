package org.janobaf2;

import lombok.AllArgsConstructor;
import lombok.extern.java.Log;

import java.util.function.Function;
import java.util.stream.Stream;

@Log
@AllArgsConstructor
public class SubscriberImpl<T> implements Subscriber<T> {
    private final Function<T, String> mapperr ;
    private final String name;


    @Override
    public void onNext(T item) {
        final var valueMapper = this.mapperr.apply(item);
        log.info("[onNext] " + item);
        log.info("[onNext] mapped" + valueMapper);
    }

    @Override
    public String getName() {
        return this.name;
    }
}
