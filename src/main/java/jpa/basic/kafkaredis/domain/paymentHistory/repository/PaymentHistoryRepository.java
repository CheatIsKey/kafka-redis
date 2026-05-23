package jpa.basic.kafkaredis.domain.paymentHistory.repository;

import jpa.basic.kafkaredis.common.entity.PaymentHistory;
import org.springframework.data.jpa.repository.JpaRepository;

public interface PaymentHistoryRepository extends JpaRepository<PaymentHistory, Long> {

    Boolean existsByPaymentId(Long paymentId);
}
