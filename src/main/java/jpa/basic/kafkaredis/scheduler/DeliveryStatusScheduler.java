package jpa.basic.kafkaredis.scheduler;

import jpa.basic.kafkaredis.common.entity.Delivery;
import jpa.basic.kafkaredis.common.enums.DeliveryStatus;
import jpa.basic.kafkaredis.domain.delivery.repository.DeliveryRepository;
import jpa.basic.kafkaredis.domain.delivery.service.DeliveryCacheService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.time.LocalDateTime;
import java.util.List;

@Slf4j
@Service
@RequiredArgsConstructor
public class DeliveryStatusScheduler {

    private final DeliveryRepository deliveryRepository;
    private final DeliveryCacheService deliveryCacheService;

    // 배송 준비 중 -> 배송 중
    // 5초에 한 번씩 실행
    @Scheduled(fixedDelay = 5000)
    @Transactional
    public void updatePreparingToShipping() {
        LocalDateTime now = LocalDateTime.now();
        LocalDateTime threshold = now.minusSeconds(10);     // 10초 전

        List<Delivery> preparingList = deliveryRepository.findByDeliveryStatusAndStatusUpdateAtBefore(
                DeliveryStatus.PREPARING, threshold
        );

        if (preparingList.isEmpty()) {
            return;
        }

        log.info("[Scheduler] Preparing to Shipping 전환 대상: {}건", preparingList.size());

        for (Delivery delivery : preparingList) {
            delivery.markShipping(now);
            deliveryRepository.save(delivery);
            deliveryCacheService.cacheDelivery(delivery);
        }
    }

    @Scheduled(fixedDelay = 5000)
    @Transactional
    public void updateShippingToCompleted() {
        LocalDateTime now = LocalDateTime.now();
        LocalDateTime threshold = now.minusSeconds(10);

        List<Delivery> shippingList = deliveryRepository.findByDeliveryStatusAndStatusUpdateAtBefore(
                DeliveryStatus.SHIPPING,
                threshold
        );

        if (shippingList.isEmpty()) {
            return;
        }

        log.info("[Scheduler] Shipping to Completed 전환 대상: {}건", shippingList.size());

        for (Delivery delivery : shippingList) {
            delivery.markCompleted(now);
            deliveryRepository.save(delivery);
            deliveryCacheService.cacheDelivery(delivery);
        }
    }
}
