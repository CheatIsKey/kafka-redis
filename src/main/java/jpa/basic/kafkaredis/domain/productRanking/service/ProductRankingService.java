package jpa.basic.kafkaredis.domain.productRanking.service;

import jpa.basic.kafkaredis.common.model.redis.RankingDto;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.ZSetOperations;
import org.springframework.stereotype.Service;

import java.time.LocalDate;
import java.util.Collections;
import java.util.List;
import java.util.Set;

@Slf4j
@Service
@RequiredArgsConstructor
public class ProductRankingService {

    // ProductRankingListener 에서 받은 메시지를 기반으로
    // 오늘 가장 많이 판매된 상품 리스트 랭킹을 만드는 과정

    // StringRedisTemplate 를 통해서 redis에 랭킹 데이터를 만들어줄 예정
    private final StringRedisTemplate stringRedisTemplate;

    public static final String PRODUCT_RANKING_DAILY_KEY = "product:ranking:";

    // 받아온 결제 완료 정보를 기준으로 오늘 판매된 상품 랭킹을 만들어주는 메서드
    public void increaseProductRanking(Long productId, LocalDate currentDate) {
        // 오늘 판매 완료된 상품을 저장할 키
        String key = PRODUCT_RANKING_DAILY_KEY + currentDate.toString();

        stringRedisTemplate.opsForZSet().incrementScore(key, String.valueOf(productId), 1);
    }

    public List<RankingDto> findProductRankingTop3InToday() {

        LocalDate currentDate = LocalDate.now();

        String key = PRODUCT_RANKING_DAILY_KEY + currentDate;

        Set<ZSetOperations.TypedTuple<String>> typedTuples =
                stringRedisTemplate.opsForZSet().reverseRangeWithScores(key, 0, 2);

        if (typedTuples == null) {
            return Collections.emptyList();
        }

        return typedTuples.stream()
                .map(tuple -> new RankingDto(tuple.getValue(), tuple.getScore()))
                .toList();
    }
}
