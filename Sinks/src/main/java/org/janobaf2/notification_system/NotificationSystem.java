package org.janobaf2.notification_system;

import lombok.Getter;
import lombok.extern.slf4j.Slf4j;
import org.janobaf2.notification_system.Models.NotificationEvent;
import org.janobaf2.notification_system.Models.Notification_status;
import org.janobaf2.notification_system.Models.Priority;
import org.janobaf2.notification_system.service.EmailService;
import org.janobaf2.notification_system.service.NotificationService;
import org.janobaf2.notification_system.service.PhoneService;
import org.janobaf2.notification_system.service.TeamsService;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.core.publisher.Sinks;
import reactor.core.scheduler.Schedulers;
import reactor.util.retry.Retry;

import java.time.Duration;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;

@Slf4j
public class NotificationSystem {
    private final Sinks.Many<NotificationEvent> mainEventSink;
    @Getter
    private final Sinks.Many<NotificationEvent> historySink;

    private final NotificationService teamsService;
    private final NotificationService emailService;
    private final NotificationService phoneService;



    private final Sinks.One<NotificationEvent> teamsSink;
    private final Sinks.One<NotificationEvent> emailSink;
    private final Sinks.One<NotificationEvent> phoneSink;


    private final ConcurrentMap<String, NotificationEvent> notificationCache;

    public NotificationSystem(
            NotificationService teamsService,
            NotificationService emailService,
            NotificationService phoneService) {
        this.mainEventSink = Sinks.many().multicast().onBackpressureBuffer();
        this.historySink = Sinks.many().replay().limit(50);

        this.teamsSink = Sinks.one();
        this.emailSink = Sinks.one();
        this.phoneSink = Sinks.one();

        this.teamsService = teamsService;
        this.emailService = emailService;
        this.phoneService = phoneService;

        this.notificationCache = new ConcurrentHashMap<>();

        setupProcessingFlows();
    }

    public NotificationSystem()
    {
        this.mainEventSink = Sinks.many().multicast().onBackpressureBuffer();
        this.historySink = Sinks.many().replay().limit(50);

        this.teamsSink = Sinks.one();
        this.emailSink = Sinks.one();
        this.phoneSink = Sinks.one();


        this.phoneService = new PhoneService();
        this.teamsService = new TeamsService();
        this.emailService = new EmailService();


        this.notificationCache = new ConcurrentHashMap<>();
        this.setupProcessingFlows();
    }
    private void setupProcessingFlows()
    {
        this.mainEventSink.asFlux()
                .doOnNext(event -> log.info("Receivend new Evemt : {} ", event))
                .doOnNext(this::updateEventStatus)
                .doOnNext(this.historySink::tryEmitNext)
                .subscribe(this::routeEventByPriority);

        this.setupTeamsProcessor();
        this.setupEmailProcessor();
        this.setupPhoneProcessor();
    }

    private void setupTeamsProcessor()
    {
        this.teamsSink.
                asMono()
               // .repeat(3)
                .flatMap(event ->
                    this.teamsService.sendNotification(event)
                            .subscribeOn(Schedulers.boundedElastic())
                            .doOnSuccess(success -> this.updateSuccess(event,Teams_channel))
                            .doOnError(error -> this.updateErrorStatus(event,Teams_channel,error))
                            .onErrorResume(error -> Mono.just(false))

                ).subscribe();
    }

    private void setupEmailProcessor()
    {
        this.emailSink.
                asMono()
               // .repeat()
                .flatMap(event ->
                        this.emailService.sendNotification(event)
                                .subscribeOn(Schedulers.boundedElastic())
                                .doOnSuccess(success -> this.updateSuccess(event,Email_channel))
                                .doOnError(error -> this.updateErrorStatus(event,Email_channel,error))
                                .onErrorResume(error -> Mono.just(false))

                ).subscribe();
    }

    private void setupPhoneProcessor()
    {
        this.phoneSink.
                asMono()
             //  .repeat()
                .flatMap(event ->
Mono.defer(() -> this.phoneService.sendNotification(event))
                                .subscribeOn(Schedulers.boundedElastic())
                                .retryWhen(Retry.fixedDelay(3, Duration.ofMillis(100)))
                                .doOnSuccess(success -> this.updateSuccess(event,Phone_channel))
                                .doOnError(error -> this.updateErrorStatus(event,Phone_channel,error))
                                .onErrorResume(error -> Mono.just(false))

                ).subscribe();
    }





    private void updateEventStatus(NotificationEvent event)
    {
        if(Objects.isNull(event.getStatus()))
        {
            event.setId(UUID.randomUUID().toString());
        }

        if(Objects.isNull(event.getStatus()))
        {
            event.setStatus(Notification_status.Pending);
        }

        this.notificationCache.put(event.getId(), event);
    }

    private void updateSuccess (NotificationEvent event , String channel )
    {
        log.info("Success Event: {} , channel : {}", event.getId(), channel);
        NotificationEvent cacheEvent = notificationCache.get(event.getId());
        if(Objects.nonNull(cacheEvent)){
            cacheEvent.setStatus(Notification_status.Delivered);
            this.historySink.tryEmitNext(cacheEvent);
        }

    }
    private void updateErrorStatus(NotificationEvent event , String channel , Throwable error)
    {
        log.error("Error to send notification by :  {} , for event : {} , error : {}",channel,event.getId(),error );
        NotificationEvent cacheEvent = notificationCache.get(event.getId());

        if(Objects.nonNull(cacheEvent)){
            cacheEvent.setStatus(Notification_status.Failed);
            this.historySink.tryEmitNext(cacheEvent);
        }
    }


    private void routeEventByPriority(NotificationEvent event)
    {
        this.teamsSink.tryEmitValue(event);
        if(event.getPriority() == Priority.HIGH || event.getPriority() == Priority.MEDIUM)
        {
            this.emailSink.tryEmitValue(event);
        }

        if(event.getPriority() == Priority.HIGH)
        {
            this.phoneSink.tryEmitValue(event);
        }

    }

    private static final String Teams_channel = "Teams";
    private static final String Email_channel = "Email";
    private static final String Phone_channel = "Phone";


    public void publishEvent(NotificationEvent event)
    {
        this.mainEventSink.tryEmitNext(event);
    }

    public Flux<NotificationEvent>getNotificationHistory()
    {
        return this.historySink.asFlux();
    }


    public Mono<NotificationEvent> getNotificationById(String id)
    {
       return Mono.justOrEmpty(notificationCache.get(id));
    }

    public Flux<NotificationEvent> retryFailedNotification()
    {
        return Flux.fromIterable(notificationCache.values())
                .filter(event -> event.getStatus() == Notification_status.Failed)
                .doOnNext(this::publishEvent);
    }


}

