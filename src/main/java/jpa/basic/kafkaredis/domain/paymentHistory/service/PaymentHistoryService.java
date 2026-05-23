package jpa.basic.kafkaredis.domain.paymentHistory.service;

import jpa.basic.kafkaredis.common.entity.PaymentHistory;
import jpa.basic.kafkaredis.common.model.kafka.event.PaymentCompletedEvent;
import jpa.basic.kafkaredis.domain.paymentHistory.repository.PaymentHistoryRepository;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

@Slf4j
@Service
@RequiredArgsConstructor
public class PaymentHistoryService {

    private final PaymentHistoryRepository paymentHistoryRepository;

    // Listener에서 읽어온 값을 DB에 저장
    @Transactional
    public void savePaymentHistory(PaymentCompletedEvent event) {
        if (paymentHistoryRepository.existsByPaymentId(event.getPaymentId())) {
            log.info("이미 처리된 결제입니다. paymentId={}", event.getPaymentId());
            return;
        }

        PaymentHistory paymentHistory = PaymentHistory.from(event);

        paymentHistoryRepository.save(paymentHistory);

        log.info("[DB] 결제 기록 저장 완료");
    }
}
