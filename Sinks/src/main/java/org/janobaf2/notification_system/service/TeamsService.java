package org.janobaf2.notification_system.service;

import lombok.extern.slf4j.Slf4j;
import org.janobaf2.notification_system.Models.NotificationEvent;
import reactor.core.publisher.Mono;

import java.util.concurrent.ThreadLocalRandom;

@Slf4j
public class TeamsService implements  NotificationService{

    public Mono<Boolean> sendNotification(NotificationEvent event)
    {
        return Mono.fromCallable(()-> {

            Thread.sleep(150);
            //simulate error with 10% probality
            if(ThreadLocalRandom.current().nextInt(10)==0)
                throw  new RuntimeException("Error on send msg in Teams");

            log.info("Msg in Teams Ok : {}" , event);
            return true;

        });
    }
}
