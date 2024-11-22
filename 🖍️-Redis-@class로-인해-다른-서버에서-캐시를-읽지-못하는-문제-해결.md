  ## 문제
        - Redis에 좌석 정보 값을 저장할 때 @class가 함께 저장되어 다른 서비스에서 읽어오지 못하는 문제가 발생함
  ## 원인
        - RedisConfiguration을 만들 때, `GenericJackson2JsonRedisSerializer()` 를 사용하면 @class 정보가 함께 저장
        
    ![좌석캐싱트러블슈팅1](https://github.com/user-attachments/assets/763ec8ae-5e17-4838-af19-2109a9890871)
        
        
        @Bean
        public RedisTemplate<String, Object> redisTemplate() {
            RedisTemplate<String, Object> template = new RedisTemplate<>();
            template.setConnectionFactory(redisConnectionFactory());
        
            template.setKeySerializer(new GenericJackson2JsonRedisSerializer());
            template.setValueSerializer(new GenericJackson2JsonRedisSerializer());
        
            return template;
        }
        
        
  ## 해결
        - RedisConfiguration 생성시 Serializer에 @class를 저장하지 않도록 설정하여 해결
        
    ![좌석캐싱트러블슈팅2](https://github.com/user-attachments/assets/f6633e12-cea9-4ffb-8e01-a554c3f53440)
        
        
        @Bean
        public RedisTemplate<String, Object> redisTemplate() {
            RedisTemplate<String, Object> template = new RedisTemplate<>();
            template.setConnectionFactory(redisConnectionFactory());
        
            ObjectMapper objectMapper = new ObjectMapper();
            objectMapper.deactivateDefaultTyping(); // @class 제거
        
            // Jackson2JsonRedisSerializer 설정
            Jackson2JsonRedisSerializer<Object> serializer = new Jackson2JsonRedisSerializer<>(objectMapper, Object.class);
        
            template.setKeySerializer(new StringRedisSerializer());
            template.setValueSerializer(serializer);
            template.setHashKeySerializer(new StringRedisSerializer());
            template.setHashValueSerializer(serializer);
        
            return template;
        }