## 작성자: 지희

## 좌석 선점 만료 구상하기

### 1. 좌석 선점 만료 확인 방법

좌석 선점 만료 시 결제 전인 주문을 삭제하고 레디스의 좌석 만료 상태를 예매 가능 상태로 변경해야 합니다. 이를 구현하기 위해 두 가지 방법을 고민해보았습니다.

  | 장점 | 단점
-- | -- | --
스케줄러를 이용한 주기적 확인 | - 이벤트 손실 위험이 없음 | - 주기적으로 Redis 데이터를 확인해야 하므로  부하 발생
Redis Keyspace Notifications | - 이벤트가 발생하는 경우에만 처리 가능 | - 이벤트 손실의 위험성 <br> - 이벤트가 자주 일어나면 부하 상승

경쟁적인 좌석 티켓팅 상황에서는 대부분 좌석을 선점하면 결제까지 이어질 것이라고 생각했습니다. 
또한, 이벤트 손실의 경우 매우 긴 주기의 스케줄러를 따로 사용하여 누락된 이벤트만  다시 처리하여 해결이 가능하다고 생각했습니다. 

따라서 더 효율적인 Redis Keyspace Notifications 이벤트로 관리하기로 하였습니다.

<br>

### 2. 분산 서비스에서 이벤트 중복 실행 문제

분산 서비스에서 같은 레디스 키 만료 이벤트를 모든 서비스가 받아 중복 실행할 수 있다는 문제가 발생하였습니다. 이를 해결하기 위해 아래 두 가지 방식을 고민해보았습니다.


  | 장점 | 단점
-- | -- | --
Lettuce 스핀락 | - 락 획득이 더 빠름 | - 분산 환경에서 불안정적 <br> - 락을 기다리는 동안 polling 방식으로  락 해제를 확인해 CPU 부하가 높음
Redisson 분산락 | - 분산 환경에서 안정적 | - 락 획득이 더 느림

좌석 선점 만료 이벤트의 경우 성능보다는 안정성이 더  중요하다고 판단해 분산 환경에서 안정적인 Redisson 분산락을 선택하였습니다.

<br>

```java
@Slf4j
@Component
@RequiredArgsConstructor
public class RedisKeyExpiredListener implements MessageListener<String> {

    private final DistributedLockService lockService;
    private final EventApplicationService eventApplicationService;

    private static final int LOCK_TIMEOUT = 60;

    @Override
    public void onMessage(CharSequence channel, String expiredKey) {
        if(expiredKey.startsWith(PRE_RESERVE_SEAT_KEY) && expiredKey.split(":").length == 3) {
            log.info("Seat ttl key has expired: {}", expiredKey);

            String scheduleId = expiredKey.split(":")[1].replaceAll("[{}]", "");
            String seatId = expiredKey.split(":")[2];
            String lockKey = CACHE_SCHEDULER_LOCK_KEY + ":" + seatId;

            try {
                boolean executed = lockService.executeWithLock(lockKey, 0, LOCK_TIMEOUT, () -> {
                    publishPreReserveExpire(UUID.fromString(scheduleId), UUID.fromString(seatId));
                });

                if (!executed) {
                    log.warn("Another server is running");
                }

                log.info("Successfully handle expired seat TTL key: {}", expiredKey);
            } catch (Exception e) {
                log.error("Error occurred while handling expired seat TTL key [{}]: {}", expiredKey, e.getMessage(), e);
            }

        }
    }

    private void publishPreReserveExpire(UUID scheduleId, UUID seatId) {
        val event = SeatPreReserveExpiredEvent.create(scheduleId, seatId);
        eventApplicationService.publishSeatPreReserveExpiredEvent(event);
    }

}
```

- 서비스 1

![image](https://github.com/user-attachments/assets/a3172da9-9222-4e3a-9bc4-07f0be994eca)

- 서비스 2

![image](https://github.com/user-attachments/assets/3813936d-3fa9-4329-ae0a-00e08f73baa9)
