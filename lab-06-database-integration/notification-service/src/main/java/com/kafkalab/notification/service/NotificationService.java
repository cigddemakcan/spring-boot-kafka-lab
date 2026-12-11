package com.kafkalab.notification.service;

import com.kafkalab.notification.entity.Notification;
import com.kafkalab.notification.event.OrderEvent;
import com.kafkalab.notification.repository.NotificationRepository;
import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Service;

@Service
@RequiredArgsConstructor
public class NotificationService {

    private final NotificationRepository notificationRepository;

    public void createNotification(OrderEvent event) {

        Notification notification = new Notification();

        notification.setOrderId(event.orderId());
        notification.setCustomerId(event.customerId());
        notification.setMessage(
                "Your order has been created successfully."
        );

        notificationRepository.save(notification);
    }
}