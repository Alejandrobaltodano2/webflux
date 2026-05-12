package notification_system_test;


import org.janobaf2.notification_system.Models.NotificationEvent;
import org.janobaf2.notification_system.Models.Notification_status;
import org.janobaf2.notification_system.Models.Priority;
import org.janobaf2.notification_system.NotificationSystem;
import org.janobaf2.notification_system.service.EmailService;
import org.janobaf2.notification_system.service.NotificationService;
import org.janobaf2.notification_system.service.PhoneService;
import org.janobaf2.notification_system.service.TeamsService;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Scheduler;
import reactor.test.StepVerifier;
import reactor.test.scheduler.VirtualTimeScheduler;


import java.time.Duration;
import java.time.LocalDateTime;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;

import static org.mockito.Mockito.*;
import static  org.mockito.ArgumentMatchers.any;
public class NotificationSystemTest {

    private NotificationService mockTeamsService;

    private NotificationService mockEmailService;

    private NotificationService mockPhoneService;

    private NotificationSystem notificationSystem;

    private AtomicInteger teamsCallCount;
    private AtomicInteger emailCallCount;
    private AtomicInteger phoneCallCount;

    @BeforeEach
    void setup()
    {
        teamsCallCount = new AtomicInteger(0);
        emailCallCount = new AtomicInteger(0);
        phoneCallCount = new AtomicInteger(0);

        mockTeamsService = mock(TeamsService.class);
        mockEmailService = mock(EmailService.class);
        mockPhoneService = mock(PhoneService.class);

        when(this.mockTeamsService.sendNotification(any(NotificationEvent.class))).thenAnswer( invocation -> {
            this.teamsCallCount.incrementAndGet();
            return Mono.just(true);
        } );

        when(this.mockEmailService.sendNotification(any(NotificationEvent.class))).thenAnswer( invocation -> {
            this.emailCallCount.incrementAndGet();
            return Mono.just(true);
        } );
        when(this.mockPhoneService.sendNotification(any(NotificationEvent.class))).thenAnswer( invocation -> {
            this.phoneCallCount.incrementAndGet();
            return Mono.just(true);
        } );

        this.notificationSystem = new NotificationSystem(mockTeamsService, mockEmailService, mockPhoneService);
    }


    @Test
    @DisplayName("Should process events with  Low priority ")
    void testLowPriority()
    {
        NotificationEvent event = this.createTestEvent(Priority.LOW);
        this.notificationSystem.publishEvent(event);
        this.sleep(500);
        verify(mockTeamsService,times(1)).sendNotification(any());
        verify(mockEmailService,never()).sendNotification(any());
        verify(mockPhoneService,never()).sendNotification(any());

        assert this.teamsCallCount.get() == 1;
        assert this.emailCallCount.get() == 0;
        assert this.phoneCallCount.get() == 0;
    }



    @Test
    @DisplayName("Should send events with MEDIUM priority")
    void mediumPriorityEventsShouldGoToTeamsAndEmail() {
        NotificationEvent testEvent = createTestEvent(Priority.MEDIUM);

        notificationSystem.publishEvent(testEvent);

        verify(mockTeamsService, times(1)).sendNotification(any());
        verify(mockEmailService, times(1)).sendNotification(any());
        verify(mockPhoneService, never()).sendNotification(any());

        assert teamsCallCount.get() == 1;
        assert emailCallCount.get() == 1;
        assert phoneCallCount.get() == 0;
    }

    @Test
    @DisplayName("Should send events with HIGH priority")
    void highPriorityEventsShouldGoToAllChannels() {
        NotificationEvent testEvent = createTestEvent(Priority.HIGH);

        notificationSystem.publishEvent(testEvent);

        verify(mockTeamsService, times(1)).sendNotification(any());
        verify(mockEmailService, times(1)).sendNotification(any());
        verify(mockPhoneService, times(1)).sendNotification(any());

        assert teamsCallCount.get() == 1;
        assert emailCallCount.get() == 1;
        assert phoneCallCount.get() == 1;
    }

    @Test
    @DisplayName("Should  history  keep last 3 events")
    void shoudHistoryKeep3Events()
    {
        NotificationEvent testEvent  = createTestEvent(Priority.LOW);
        NotificationEvent testEvent2 = createTestEvent(Priority.MEDIUM);
        NotificationEvent testEvent3= createTestEvent(Priority.HIGH);

        notificationSystem.publishEvent(testEvent);
        notificationSystem.publishEvent(testEvent2);
        notificationSystem.publishEvent(testEvent3);

        StepVerifier.create(notificationSystem.getNotificationHistory().take(3)).expectNextCount(3).verifyComplete();

    }


    @Test
    @DisplayName("Should Retry 3 Attempts When  Phone Service Fails")
    void testRetryPhoneAttempts()
    {
        AtomicInteger attempCounter = new AtomicInteger(0);
        when(this.mockPhoneService.sendNotification(any(NotificationEvent.class))).thenAnswer( invocation -> {
            int attempt = attempCounter.incrementAndGet();
            if(attempt <= 2)
            {
                return Mono.error(new RuntimeException("Error on send msg in Phone"));
            }
            else {
                phoneCallCount.incrementAndGet();
                return Mono.just(true);

            }
        } );

        NotificationEvent event = this.createTestEvent(Priority.HIGH);
        this.notificationSystem.publishEvent(event);

        this.sleep(2000);
        assert attempCounter.get() >=3;
        assert  phoneCallCount.get() == 1;

    }


    @Test
    @DisplayName("How to use Virtual time")
    void testVirtualTime()
    {
        VirtualTimeScheduler virtualTimeScheduler = VirtualTimeScheduler.create();

        NotificationService teams = mock(NotificationService.class);
        NotificationService phone = mock(NotificationService.class);
        NotificationService email = mock(NotificationService.class);


        when(teams.sendNotification(any(NotificationEvent.class)))
                .thenAnswer(inv -> Mono.just(true).delayElement(Duration.ofMillis(150), virtualTimeScheduler));

        when(phone.sendNotification(any(NotificationEvent.class)))
                .thenAnswer(inv -> Mono.just(true).delayElement(Duration.ofMillis(300), virtualTimeScheduler));

        when(email.sendNotification(any(NotificationEvent.class)))
                .thenAnswer(inv -> Mono.just(true).delayElement(Duration.ofMillis(1000), virtualTimeScheduler));

        NotificationSystem testSystem = new NotificationSystem(teams, email, phone);

        NotificationEvent event = this.createTestEvent(Priority.HIGH);

        testSystem.publishEvent(event);

        virtualTimeScheduler.advanceTimeBy(Duration.ofMillis(1500));
        StepVerifier.withVirtualTime(() -> testSystem.getNotificationHistory().take(1))
                .expectNextMatches(element -> element.getStatus() == Notification_status.Delivered)
                .verifyComplete();
    }


    private NotificationEvent createTestEvent(Priority priority) {
        return NotificationEvent.builder()
                .id(UUID.randomUUID().toString())
                .source("TEST")
                .message("Test msg with priority: " + priority.toString())
                .priority(priority)
                .timestamp(LocalDateTime.now())
                .status(Notification_status.Pending)
                .build();
    }
    private void sleep(long mills) {
        try {
            Thread.sleep(mills);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

}
