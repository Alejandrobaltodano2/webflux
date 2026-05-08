package org.janobaf2.pipelines;

import org.janobaf2.Database.Database;
import org.janobaf2.models.Videogame;
import reactor.core.publisher.Mono;

public class PipelineSumAllPricesInDiscount {

    /*
          Sum all prices of each videogame in discount
     */
    public static Mono<Double> getSumAllPricesInDiscount() {
        return Database.getVideogamesFlux()
                       .filter(Videogame::getIsDiscount)
                       .map(Videogame::getPrice)
                       .reduce(0.0,Double::sum);
    }
}
