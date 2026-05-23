package jpa.basic.kafkaredis.common.entity;

import jakarta.persistence.*;
import jpa.basic.kafkaredis.common.enums.DeliveryStatus;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Getter;
import lombok.NoArgsConstructor;

import java.time.LocalDateTime;

@Getter
@Entity
@Table(name = "deliveries")
@NoArgsConstructor
@AllArgsConstructor
@Builder
public class Delivery {

    @Id @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;

    private Long orderId;
    private Long paymentId;
    private Long productId;
    private Long userId;

    @Enumerated(EnumType.STRING)
    private DeliveryStatus deliveryStatus;

    private LocalDateTime paidAt;   // 결제완료 시간

    private LocalDateTime statusUpdateAt;   // 마지막 배송 상태 업데이트 시간

    // 배송 시작
    public void markShipping(LocalDateTime now) {
        this.deliveryStatus = DeliveryStatus.SHIPPING;
        this.statusUpdateAt = now;
    }

    // 배송 완료
    public void markCompleted(LocalDateTime now) {
        this.deliveryStatus = DeliveryStatus.COMPLETED;
        this.statusUpdateAt = now;
    }
}
