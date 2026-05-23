package jpa.basic.kafkaredis.domain.delivery.repository;

import jpa.basic.kafkaredis.common.entity.Delivery;
import jpa.basic.kafkaredis.common.enums.DeliveryStatus;
import org.springframework.data.jpa.repository.JpaRepository;

import java.time.LocalDateTime;
import java.util.List;

public interface DeliveryRepository extends JpaRepository<Delivery, Long> {

    List<Delivery> findTop20ByUserIdOrderByStatusUpdateAtDesc(Long userId);

    List<Delivery> findByDeliveryStatusAndStatusUpdateAtBefore(DeliveryStatus deliveryStatus, LocalDateTime updateAt);
}
