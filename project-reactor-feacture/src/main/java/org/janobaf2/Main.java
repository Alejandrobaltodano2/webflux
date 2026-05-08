package org.janobaf2;

import lombok.Data;
import lombok.extern.slf4j.Slf4j;
import org.janobaf2.Database.Database;
import org.janobaf2.Error_handler.FallBackService;
import org.janobaf2.Error_handler.HandlerDisabledVideogame;
import org.janobaf2.callbacks.CallBacksExample;
import org.janobaf2.models.Console;
import org.janobaf2.models.Videogame;
import org.janobaf2.pipelines.PipelineAllComments;
import org.janobaf2.pipelines.PipelineSumAllPricesInDiscount;
import org.janobaf2.pipelines.PipelineTopSelling;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.util.context.Context;

import java.time.Duration;

@Slf4j
public class Main {
    private static Boolean videgameForConsole(Videogame game, Console console)
    {
        return game.getConsole() == console || game.getConsole()== Console.ALL;
    }
    public static void main(String[] args) throws InterruptedException {


//        //publisher
//        Mono<String> mono = Mono.just("Hello, World!")
//                .doOnNext(value -> log.info("[onNext]: "+ value))
//                .doOnSuccess(value -> log.info("[onSuccess]: "+ value))
//                .doOnError(error -> log.info("[onError]: "+ error.getMessage()))
//                ;
//
//
//        //Consumer
//        mono.subscribe(
//                data->log.info("[Recieved data]: "+ data),
//                err ->log.info("[Error]: "+ err.getMessage()),
//                () -> log.info("[Completed]")
//        );



        /*
            //publisher
        Flux<String> flux = Flux.just("Java", "Spring", "Reactor")
                .doOnNext(value -> log.info("[onNext]: "+ value))
                .doOnComplete(() -> log.info("[onComplete]"))
                .doOnError(error -> log.info("[onError]: "+ error.getMessage()))
                ;

        //Consumer
        flux.subscribe(
                data->log.info("[Recieved data]: "+ data),
                err ->log.info("[Error]: "+ err.getMessage()),
                () -> log.info("[Completed]")
        );

         */
        /*
        PipelineTopSelling.getTopSellingVideoGames().subscribe(System.out::println);
        PipelineSumAllPricesInDiscount
                .getSumAllPricesInDiscount()
                .subscribe(System.out::println);

        PipelineAllComments.getAllReviewsComments().subscribe(System.out::println);

         */
        /*
        //FlatMap
        Flux<String> fluxA = Flux.just("1","2"); //From Reactive monmgo

        Flux<String> fluxB = Flux.just("A","B","C");//From WebClient

        Flux<String> combined = fluxA.flatMap(strA -> fluxB.map(strB -> strA + " -  "+ strB ));

        combined.map(String::toLowerCase).doOnNext(System.out::println).subscribe();
         */
    /*
        //concat y merge

        Flux<String> fluxA = Flux.just("1","2","3").delayElements(Duration.ofMillis(100)); //From Reactive monmgo

        Flux<String> fluxB = Flux.just("A","B","C").delayElements(Duration.ofMillis(50));//From WebClient

        Flux<String> combinedMerge = Flux.merge(fluxA, fluxB);
        combinedMerge.doOnNext(System.out::println).blockLast();
        System.out.printf("-------------------\n");
        Flux<String> combinedenConcat = Flux.concat(fluxA, fluxB);
        combinedenConcat.doOnNext(System.out::println).blockLast();




        //zip

        Flux<String> fluxShipments = Flux.just("Shipment1", "Shipment2", "Shipment3").delayElements(Duration.ofMillis(100));
        Flux<String> fluxWareHouse = Flux.just("Stock1", "Stock2", "Stock3").delayElements(Duration.ofMillis(50));
        Flux<String> fluxPayments = Flux.just("Pay1", "Pay2" , "Pay3").delayElements(Duration.ofMillis(150));
        Flux<String> fluxConfirm = Flux.just("Confirm1", "Confirm2", "Confirm3").delayElements(Duration.ofMillis(20));

        //Flux<String> reportFlux = Flux.zip(fluxShipments,fluxWareHouse, (shipment,stock)->
          //          shipment + " - " + stock
            //    );
        Flux<String> reportFlux = Flux.zip(fluxShipments,fluxWareHouse, fluxPayments, fluxConfirm)
                .map(tupla ->
                        tupla.getT1() + " - " + tupla.getT2() + " - " + tupla.getT3() + " - " + tupla.getT4());
        reportFlux.doOnNext(System.out::println).blockLast();
        */

        //handle
         // HandlerDisabledVideogame.handleDisabledVideogameDefault().subscribe(System.out::println);


        //Fallback
        //FallBackService.callFallBack().subscribe(v-> log.info(v.toString()));

        /*
        //Callbacks

        CallBacksExample.callbacks().subscribe(
                data -> log.debug(data.getName()), //onNext
                        err -> log.error(err.getMessage()), //onError
                        () -> log.info("Finish subs") //onFinally
                );


         */
    /*
        //context
        Database.getVideogamesFlux()
                .filterWhen(videogame ->
                    Mono.deferContextual(ctx -> {
                       var userId = ctx.getOrDefault("userId","0");
                       if (userId.startsWith("1"))
                       {
                           return Mono.just(videgameForConsole(videogame, Console.XBOX));

                       }
                       else {
                           if (userId.startsWith("2"))
                               return Mono.just(videgameForConsole(videogame, Console.PLAYSTATION));
                       }

                    return Mono.just(false);

                }))
                .contextWrite(Context.of("userId","10020192"))
                .subscribe(vg -> log.info("Recomendacion para el usuario: juego {} para la consola {} " , vg.getName(), vg.getConsole()));


     */

        Flux<Integer> coldPublisher = Flux.range(1,10);

        log.info("Cold Publisher ");

        log.info("Subs 1 subscriber :");
        coldPublisher.subscribe(n -> log.info("[S1]: {}", n));



        log.info("Subs 2 subscriber :");
        coldPublisher.subscribe(n -> log.info("[S2]: {}", n));


        log.info("Subs 3 subscriber :");
        coldPublisher.subscribe(n -> log.info("[S3]: {}", n));



        Flux<Long> hotpublisher = Flux.interval(Duration.ofSeconds(1)).publish().autoConnect();

        log.info("hot Publisher ");

        log.info("Subs 4 subscriber :");
        hotpublisher.subscribe(n -> log.info("[S4]: {}", n));

        Thread.sleep(2000);

        log.info("Subs 5 subscriber :");
        hotpublisher.subscribe(n -> log.info("[S5]: {}", n));

        Thread.sleep(1000);

        log.info("Subs 6 subscriber :");
        hotpublisher.subscribe(n -> log.info("[S6]: {}", n));

        Thread.sleep(10000);


    }
}