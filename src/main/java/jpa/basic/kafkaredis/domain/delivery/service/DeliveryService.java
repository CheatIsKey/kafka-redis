package jpa.basic.kafkaredis.domain.delivery.service;

import jpa.basic.kafkaredis.common.entity.Delivery;
import jpa.basic.kafkaredis.common.enums.DeliveryStatus;
import jpa.basic.kafkaredis.common.model.kafka.event.PaymentCompletedEvent;
import jpa.basic.kafkaredis.domain.delivery.repository.DeliveryRepository;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;

import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;

@Slf4j
@Service
@RequiredArgsConstructor
public class DeliveryService {

    private final DeliveryRepository deliveryRepository;
    private final DeliveryCacheService deliveryCacheService;

    // Listener에서 받아온 이벤트를 기준으로 배송 데이터 생성
    public void createDeliveryFromPayment(PaymentCompletedEvent event) {
        // 해당 이벤트를 기준으로 배송 데이터를 생성
        LocalDateTime paidAt = LocalDateTime.parse(
                event.getPaidAt(),
                DateTimeFormatter.ISO_LOCAL_DATE_TIME
        );
        
        Delivery delivery = Delivery.builder()
                .orderId(event.getOrderId())
                .paymentId(event.getPaymentId())
                .productId(event.getProductId())
                .userId(event.getUserId())
                .deliveryStatus(DeliveryStatus.PREPARING)
                .paidAt(paidAt)
                .statusUpdateAt(paidAt)
                .build();

        deliveryRepository.save(delivery);

        log.info("[Delivery DB] 배송 준비 생성");

        deliveryCacheService.cacheDelivery(delivery);
    }
}
