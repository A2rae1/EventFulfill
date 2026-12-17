package cn.hm.event.security;

import io.lettuce.core.ClientOptions;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.autoconfigure.data.redis.LettuceClientOptionsBuilderCustomizer;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

@Configuration(proxyBeanMethods = false)
class RedisReconnectConfiguration {
  @Bean
  @ConditionalOnProperty(name = "app.redis-reject-disconnected-commands", havingValue = "true")
  LettuceClientOptionsBuilderCustomizer rejectDisconnectedCommands() {
    return options -> options.disconnectedBehavior(ClientOptions.DisconnectedBehavior.REJECT_COMMANDS);
  }
}
