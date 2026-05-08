package org.janobaf2.Error_handler;

import org.janobaf2.Database.Database;
import org.janobaf2.models.Console;
import org.janobaf2.models.Videogame;
import reactor.core.publisher.Flux;

import java.util.List;

public class HandlerDisabledVideogame {
    private final static Videogame default_videogame =  Videogame.builder()
            .name("DEFAULT")
            .price(0.0)
            .console(Console.ALL)
            .reviews(List.of(
            ))
            .officialWebsite("https://www.default.com/V")
            .isDiscount(true)
            .totalSold(0)
            .build();

    public static Flux<Videogame> handleDisabledVideogame()
    {
        return Database.getVideogamesFlux().handle((vg,sink)
                -> {
            if (Console.DISABLE == vg.getConsole()){
                sink.error(new RuntimeException("VideoGame is disable : "+ vg.getName()));
                return ;
            }
            sink.next(vg);
        }).onErrorResume(
                error->{
                    System.out.println("Error detect : " + error.getMessage());
                    return Flux.merge(Database.getVideogamesFlux(),Database.fluxAssassinsDefault);
                }
        ).cast(Videogame.class).distinct(Videogame::getName);
    }

    public static Flux<Videogame> handleDisabledVideogameDefault()
    {
        return Database.getVideogamesFlux().handle((vg,sink)
                -> {
            if (Console.DISABLE == vg.getConsole()){
                sink.error(new RuntimeException("VideoGame is disable : "+ vg.getName()));
                return ;
            }
            sink.next(vg);
        }).onErrorReturn(default_videogame).cast(Videogame.class);
    }
}
