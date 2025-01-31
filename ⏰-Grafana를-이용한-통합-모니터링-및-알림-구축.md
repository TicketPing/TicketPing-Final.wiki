## 작성자: 지희

MSA에서는 많은 서비스가 실행되기 때문에, 이를 각각 모니터링 하는 것이 어렵습니다. 이에 모든 서비스를 통합하여 모니터링할 수 있는 시스템을 구축하였습니다.

## 1. 메트릭 모니터링

오픈소스로 무료로 사용이 가능하고, 가장 많이 사용되고 있는 Prometheus와 Grafana를 이용해 모니터링을 구현하였습니다.

### 1.1. 스프링 모니터링 대시보드

그라파나의 스프링 대시보드를 이용해 Prometheus의 매트릭을 한 눈에 확인할 수 있습니다.

<details>
<summary>그라파나 스프링 대시보드</summary>

![image](https://github.com/user-attachments/assets/560a5194-1b06-442d-a6ea-a1bc28337509)

</details>


### 1.2. 장애 예방을 위한 알림 설정

많은 서비스를 계속 관찰하여 장애를 예방하는 것이 어렵기 때문에, 장애가 예측될 경우 알림을 통해 대비할 수 있습니다. cpu 사용량 알림을 통해 장애에 대비해보았습니다.

티켓팅은 순간 트래픽이 높아질 수 있기 때문에, 사용량이 매우 높아졌을 때 즉시 알림과 1분간 평균 사용량 제한치를 넘은 경우 알림을 모두 구현하여 순간적인 부하와 지속적인 부하에 모두 대비하고자 하였습니다.

<details>
<summary>CPU 사용량 80% 이상 시 즉시 알림</summary>

![image](https://github.com/user-attachments/assets/e6a81514-0c49-443d-b667-aa64139820a2)

</details>

<details>
<summary>1분간 평균 CPU 사용량 50% 이상 알림</summary>

![image](https://github.com/user-attachments/assets/48140208-b338-493c-950f-09831f638fcd)

</details>
    

## 2. 로그 모니터링

Docker로 각 서비스를 실행하여 로그 확인을 위해 각각 터미널을 이용하여 로그를 띄워야 하는 불편함이 존재하였습니다. 이에 로그 모니터링을 통해 한 화면에서 로그를 쉽게 모니터링하고 분석할 수 있도록 구축하였습니다.

### 2.1 ELK VS Loki

  | 장점 | 단점
-- | -- | --
Loki | 데이터 변환과 처리에 대해 더 많은 기능 제공 | 설정이 복잡하고 추가적인 서비스 설정 필요
ELK | 설정이 간단하고 Grafana를 이용해 시각화 가능 | 간단한 데이터 처리만 가능


이미 Grafana를 사용 중이고, 간단하게 로그를 통합적으로 보는 것이 목표였기 때문에 Loki를 선택하였습니다. 

<details>
<summary>Grafana를 이용한 로그 확인</summary>

![image](https://github.com/user-attachments/assets/390383a9-fdb6-4704-941a-57dda395cbcb)

</details>



## 3. 모니터링 설정 프로비저닝

협업을 하고 있는 상태에서 모니터링 설정을 공유하기 위해서 프로비저닝을 진행하였습니다.

### 3.1. 프로비저닝 방식

  | 장점 | 단점
-- | -- | --
yml 파일 이용 | 간단한 설정 가능 | Grafana 실행 후 수정 불가
API 이용 | Grafana 실행 후 수정 가능 | API를 보낼 추가적인 코드 작성 필요 (Python 등)


알람 설정을 자주 바꿀 것이 아니었기 때문에, 설정이 간단한 yml 파일을 이용한 프로비저닝을 선택하였습니다.

<br>

![image](https://github.com/user-attachments/assets/a5b06961-62da-4251-86c2-fcad12a7904f)
```java
  grafana:
    image: grafana/grafana
    container_name: grafana
    ports:
      - "3000:3000"
    environment:
      - GF_SECURITY_ADMIN_USER=admin
      - GF_SECURITY_ADMIN_PASSWORD=0000
      - GF_USERS_ALLOW_SIGN_UP=false
      - GF_DISCORD_WEBHOOK_URL=${GF_DISCORD_WEBHOOK_URL}
    volumes:
      - ../monitoring/grafana/provisioning/:/etc/grafana/provisioning/
    depends_on:
      - prometheus
      - loki
```