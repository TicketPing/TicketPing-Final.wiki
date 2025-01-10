## 작성자: 지희

## 0. 좌석 선점 동시성 문제

좌석 선점 시 동시에 같은 좌석을 선점하려고 하는 경우, 여러 명에게 좌석 선점 성공을 반환하는 동시성 문제가 발생하였습니다.

<br>

## 1. 해결 방안 고민

Redis 데이터의 동시성 문제를 해결할 수 있는 Lua Script를 이용한 원자적 처리와, 분산락을 이용한 처리 두 가지 방법을 고민하였습니다.

### 1-1. 장단점 비교

  | 장점 | 단점
-- | -- | --
Lua Script | - 네트워크 호출을 최소화할 수 있음 <br> - 락 해제 오류에 대한 위험성 없음 | - Redis 기본 함수를 알아야 함 <br> - Spring 실행 시 디버깅이 어려움
분산락 | - Spring 코드로 디버깅이 편리 <br> - Redis 함수를 알지 못해도 쉽게 구현 가능 | - 분산락을 얻기 위한 네트워크 호출이 늘어남 <br> - 분산락이 해제되지 않을 가능성이 존재

<br>

### 1-2. Jmeter 성능 테스트

좌석 선점은 빠른 속도가 중요하다고 생각해 로컬 컴퓨터에서 `1,000`명의 동시 좌석 선점 속도를 비교해보았습니다.

(CPU: AMD Ryzen 7 5700G, RAM: 32GB)

<p align="left">
  <img src="https://github.com/user-attachments/assets/4261228a-4a3c-40b7-80ca-12cd1e9314d2" alt="image" width="85%">
</p>


동일 환경에서 테스트한 결과 Lua Script에서 응답 속도가 2배 빠르고, 처리량도 더 높은 것을 확인할 수 있었습니다.

<br>

<details>
<summary>결과 상세</summary>

-  Lua Script

   ![LuaScript](https://github.com/user-attachments/assets/1623bcf9-29fc-4b7c-b9ac-726b1a39436a)

-  분산락

   ![Distributed Lock](https://github.com/user-attachments/assets/157b9dc0-ffab-402f-89b8-061ef566cbab)

</details>

<br>

### 1-3. 결론

두 방식의 장단점과 실제 성능 결과를 바탕으로 속도도 빠르고 더 안정성도 높은 Lua Script를 활용해 좌석 선점을 구현하였습니다.

<br>

## 2. Lua Script를 이용한 좌석 선점

### 2-1. Lua Script 좌석 선점 코드

Lua Script 코드를 따로 작성하고, Spring 실행 시 이를 읽어오는 Config 파일을 만들어 Lua Script 파일을 수정, 관리하기 편하게 작성하였습니다.

<details>
<summary>Lua Script 코드</summary>
    
    ```java
    # preReserveScript.lua
    
    local hashKey  = KEYS[1]
    local ttlKey = KEYS[2]
    local seatId = "\"" .. ARGV[1] .. "\""
    local userId = ARGV[2]
    local ttl = tonumber(ARGV[3])
    
    local seatData = redis.call("HGET", hashKey, seatId)
    
    if not seatData then
        return "SEAT_CACHE_NOT_FOUND"
    end
    
    local seatData = redis.call("HGET", hashKey, seatId)
    local seatObj = cjson.decode(seatData)
    
    if seatObj.seatStatus ~= "AVAILABLE" then
        return "SEAT_ALREADY_TAKEN"
    end
    
    seatObj.seatStatus = "HELD"
    redis.call("HSET", hashKey, seatId, cjson.encode(seatObj))
    
    redis.call("SET", ttlKey, userId)
    redis.call("EXPIRE", ttlKey, ttl)
    
    return "SUCCESS"
    ```
    
</details>

<details>
<summary>config 코드</summary>
    
    ```java
    @Configuration
    @RequiredArgsConstructor
    public class RedissonLuaScriptConfig {
    
        private final RedissonReactiveClient redissonClient;
    
        @Bean
        public String PreReserveScript() throws IOException {
            return loadScript("scripts/preReserveScript.lua");
        }
    
        private String loadScript(String scriptPath) throws IOException {
            String script = StreamUtils.copyToString(
                    new ClassPathResource(scriptPath).getInputStream(),
                    StandardCharsets.UTF_8
            );
            return redissonClient.getScript().scriptLoad(script).block();
        }
    
    }
    ```
   
</details>

<details> 
<summary>Lua Script 실행 코드</summary>
    
    ```java
    @Service
    @RequiredArgsConstructor
    public class LuaScriptService {
        private final RedissonClient redissonClient;
        private final String preReserveScript;
    
        public void preReserveSeat(UUID scheduleId, UUID seatId, UUID  userId) {
            String hashKey = SEAT_CACHE_KEY +":{" + scheduleId + "}";
            String ttlKey = PRE_RESERVE_SEAT_KEY + ":{" + scheduleId + "}:" + seatId;
    
            String response = redissonClient.getScript(StringCodec.INSTANCE)
                    .evalSha(
                            RScript.Mode.READ_WRITE,
                            preReserveScript,
                            RScript.ReturnType.VALUE,
                            Arrays.asList(hashKey, ttlKey),
                            seatId.toString(), userId.toString(), PRE_RESERVE_TTL
                    );
    
            if (!response.equals("SUCCESS")) {
                throw new ApplicationException(SeatExceptionCase.getByValue(response));
            }
        }
    }
    ```
 
</details>   

<br>

### 2-2 동시성 테스트

동시에 5개의 좌석 선점 함수를 실행하고 1개의 함수에서만 성공하는 지 테스트했습니다.

Lua Script를 적용하여 테스트에 통과할 수 있었습니다.

<br>

<details>
<summary>테스트 코드</summary>
    
    ```java
    @Test
        public void testPreReserveSeatConcurrency() throws InterruptedException {
            UUID scheduleId = UUID.fromString("8fb9facb-2a07-47f7-aed6-05f5e7928b3e");
            UUID seatId = UUID.fromString("59f33c13-7aa7-49be-9caa-767972ec12b9");
            UUID userId = UUID.randomUUID();
    
            ExecutorService executor = Executors.newFixedThreadPool(5);
            CountDownLatch latch = new CountDownLatch(5);
            AtomicInteger successCount = new AtomicInteger(0);
    
            for (int i = 0; i < 5; i++) {
                executor.submit(() -> {
                    try {
                        luaScriptService.preReserveSeat(scheduleId, seatId,  userId);
                        if (successCount.incrementAndGet() == 1) {
                            System.out.println("예약 성공!");
                        }
                    } catch (ApplicationException e) {
                        assertEquals(e.getMessage(), "좌석이 이미 점유되어 있습니다.");
                    } finally {
                        latch.countDown();
                    }
                });
            }
    
            latch.await();
    
            assertEquals(1, successCount.get(), "성공한 예약은 1번만 있어야 합니다.");
            executor.shutdown();
        }
    ```
</details>

- Lua Script 적용  전
  
  ![image](https://github.com/user-attachments/assets/67e38331-92b8-4df1-981a-7da04e894fd7)

- Lua Script 적용 후

  ![image](https://github.com/user-attachments/assets/337cfd68-817f-4a6c-8cee-5e9ee0a023f4)
