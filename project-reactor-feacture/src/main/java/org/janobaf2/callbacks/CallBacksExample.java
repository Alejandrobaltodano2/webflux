package org.janobaf2.callbacks;

import lombok.extern.slf4j.Slf4j;
import org.janobaf2.Database.Database;
import org.janobaf2.models.Videogame;
import reactor.core.publisher.Flux;

import java.time.Duration;


@Slf4j
public class CallBacksExample {
    public static Flux<Videogame> callbacks()
    {
        return Database.getVideogamesFlux()

                .doOnSubscribe( subs -> log.info("[doOnSubscribe] "))
                .doOnRequest(n -> log.info("[doOnRequest] : {}", n))
                .doOnNext(vg -> log.info("[doOnNext] : {}", vg.getName()))
                .doOnCancel(() -> log.warn("[doOnCancel] : Subscription cancelled"))
                .doOnError(err -> log.error("[doOnError] : {}", err.getMessage()))
                .doOnComplete(() -> log.info("[doOnComplete] : All videogames emitted);"))
                .doOnTerminate(() -> log.info("[doOnTerminate] : Stream terminated (completed or error)"))
                .doFinally(signal -> log.warn("[doFinally] : Stream ended with signal: {}", signal));
    }
}
