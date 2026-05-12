package org.janobaf2.notification_system.service;

import org.janobaf2.notification_system.Models.NotificationEvent;
import reactor.core.publisher.Mono;

public interface NotificationService {
    Mono<Boolean> sendNotification(NotificationEvent event);

}
