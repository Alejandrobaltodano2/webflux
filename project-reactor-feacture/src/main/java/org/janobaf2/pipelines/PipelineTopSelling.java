package org.janobaf2.pipelines;


import org.janobaf2.Database.Database;
import org.janobaf2.models.Videogame;
import reactor.core.publisher.Flux;

public class PipelineTopSelling {

    /* Return all names of VideoGames with have a sold > 80 */
    public static Flux<String> getTopSellingVideoGames() {
        return Database.getVideogamesFlux().filter(videogame -> videogame.getTotalSold() > 80)
                .map(Videogame::getName);

    }

}
