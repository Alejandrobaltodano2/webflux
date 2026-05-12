package org.janobaf2.notification_system.service;

import lombok.extern.slf4j.Slf4j;
import org.janobaf2.notification_system.Models.NotificationEvent;
import reactor.core.publisher.Mono;

import java.util.concurrent.ThreadLocalRandom;

@Slf4j
public class EmailService implements  NotificationService{

    public Mono<Boolean> sendNotification(NotificationEvent event)
    {
        return Mono.fromCallable(()-> {

            Thread.sleep(300);
            //simulate error with 15% probality
            if(ThreadLocalRandom.current().nextInt(100)<=15)
                throw  new RuntimeException("Error on send msg in Email");

            log.info("Msg in Email Ok : {}" , event);
            return true;

        });
    }
}
