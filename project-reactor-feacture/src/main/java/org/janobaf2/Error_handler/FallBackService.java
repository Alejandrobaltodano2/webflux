package org.janobaf2.Error_handler;

import lombok.extern.slf4j.Slf4j;
import org.janobaf2.Database.Database;
import org.janobaf2.models.Console;
import org.janobaf2.models.Videogame;
import reactor.core.publisher.Flux;

@Slf4j
public class FallBackService {
    public static Flux<Videogame>  callFallBack()
    {
        return Database.getVideogamesFlux().handle((vg, sink)
                -> {
            if (Console.DISABLE == vg.getConsole()){
                sink.error(new RuntimeException("VideoGame is disable : "+ vg.getName()));
                return ;
            }
            sink.next(vg);
        }).retry(5)
                .onErrorResume(
                error->{
                log.error("Database is Falling");

                return Database.fluxFallBack;
                }
        ).repeat(1)
                .cast(Videogame.class);
    }
}
