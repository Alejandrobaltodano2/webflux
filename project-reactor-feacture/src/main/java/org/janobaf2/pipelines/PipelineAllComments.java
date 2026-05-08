package org.janobaf2.pipelines;

import org.janobaf2.Database.Database;
import org.janobaf2.models.Review;
import reactor.core.publisher.Flux;

public class PipelineAllComments {
    /*
        [box] -> [items,items,items]
        [box1] -> [items,items]
        .map box -> boxwithLabel  = 2 items
        .floatMap item -> useItem(item= = 5 items
     */
    public static Flux<String> getAllReviewsComments()
    {
            return Database.getVideogamesFlux()
                    .flatMap(videogame -> Flux.fromIterable(videogame.getReviews()))
                    .map(Review::getComment);
    }
}
