  - 문제: 작업열 최대 크기 이상의 토큰이 저장되는 문제
        
        (기댓값: 100, 결과값: 208)
        
    <img width="422" alt="대기열트러블슈팅1" src="https://github.com/user-attachments/assets/0a0fd99c-2c40-4003-bcbd-3428bd346fde">
        
    
- 원인:  작업열의 토큰 카운터 값을 기반으로 분기 처리하는 부분에서, 여러 스레드가 동시에 조건을 만족하게 되어 max size이상의 토큰이 저장됨.
    
    
        public GeneralQueueTokenResponse enterWaitingQueue(String userId, String performanceId) {
                // 작업열 인원 여유 확인
                AvailableSlots availableSlots = workingQueueRepository.countAvailableSlots(CountAvailableSlotsCommand.create(performanceId));
                if (availableSlots.isLimited()) {
                    return getWaitingTokenResponse(userId, performanceId);
                }
                return getWorkingTokenResponse(userId, performanceId);
            }
        
    

- 해결: Redis의 연산들을 하나의 트랙잭션으로 묶어서 수행 가능한 Lua Script로 변경하여 해결
    
    <img width="424" alt="대기열트러블슈팅2" src="https://github.com/user-attachments/assets/d6fddd5e-fc1f-47ba-89c1-d6cc5ad66921">
        
  
  </details>  

        
