package org.janobaf2.notification_system.service;

import lombok.extern.slf4j.Slf4j;
import org.janobaf2.notification_system.Models.NotificationEvent;
import reactor.core.publisher.Mono;

import java.util.concurrent.ThreadLocalRandom;

@Slf4j
public class PhoneService implements  NotificationService{

    public Mono<Boolean> sendNotification(NotificationEvent event)
    {
        return Mono.fromCallable(()-> {

            Thread.sleep(1000);
            //simulate error with 20% probality
            if(ThreadLocalRandom.current().nextInt(100)<20)
                throw  new RuntimeException("Error on send msg in Phone");

            log.info("Msg in phone Ok : {}" , event);
            return true;

        });
    }
}
