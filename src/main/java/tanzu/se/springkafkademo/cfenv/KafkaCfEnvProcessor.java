package tanzu.se.springkafkademo.cfenv;

import io.pivotal.cfenv.core.CfEnv;
import io.pivotal.cfenv.core.CfService;
import org.springframework.boot.context.event.ApplicationEnvironmentPreparedEvent;
import org.springframework.context.ApplicationListener;
import org.springframework.core.env.ConfigurableEnvironment;
import org.springframework.core.env.MapPropertySource;

import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * Reads VCAP_SERVICES at startup and maps Kafka credentials to spring.kafka.* properties,
 * taking precedence over anything in application.properties.
 *
 * Expected service binding structure (from your service key):
 * {
 *   "credentials": {
 *     "bootstrap_servers": ["host:port", ...],
 *     "security_protocol": "SASL_PLAINTEXT",
 *     "sasl": {
 *       "mechanism": "SCRAM-SHA-512",
 *       "username": "...",
 *       "password": "..."
 *     },
 *     "tls": { "enable": true }
 *   }
 * }
 */
public class KafkaCfEnvProcessor implements ApplicationListener<ApplicationEnvironmentPreparedEvent> {

    @Override
    public void onApplicationEvent(ApplicationEnvironmentPreparedEvent event) {
        String vcapServices = System.getenv("VCAP_SERVICES");
        if (vcapServices == null || vcapServices.isBlank()) {
            return;
        }

        try {
            CfEnv cfEnv = new CfEnv();
            CfService kafkaService = findKafkaService(cfEnv);
            if (kafkaService == null) return;

            Map<String, Object> creds = kafkaService.getCredentials().getMap();
            Map<String, Object> props = new HashMap<>();

            // --- Bootstrap servers ---
            @SuppressWarnings("unchecked")
            List<String> brokers = (List<String>) creds.get("bootstrap_servers");
            if (brokers != null && !brokers.isEmpty()) {
                props.put("spring.kafka.bootstrap-servers", String.join(",", brokers));
            }

            // --- Security protocol ---
            // tls.enable:true means the broker requires TLS regardless of what security_protocol says.
            // Guard against Jackson deserialising the JSON boolean as either Boolean or String.
            @SuppressWarnings("unchecked")
            Map<String, Object> tls = (Map<String, Object>) creds.get("tls");
            boolean tlsEnabled = tls != null &&
                    "true".equalsIgnoreCase(String.valueOf(tls.get("enable")));

            String protocol = tlsEnabled ? "SASL_SSL" : (String) creds.get("security_protocol");
            if (protocol != null) {
                // Set via both paths: the first-class Spring Boot property and the direct
                // pass-through map, because Spring Boot 4 may not pick up the first-class
                // binding from a programmatic MapPropertySource.
                props.put("spring.kafka.security.protocol", protocol);
                props.put("spring.kafka.properties.security.protocol", protocol);
                props.put("spring.kafka.streams.properties.security.protocol", protocol);
            }

            // --- SASL ---
            @SuppressWarnings("unchecked")
            Map<String, Object> sasl = (Map<String, Object>) creds.get("sasl");
            if (sasl != null) {
                String mechanism = (String) sasl.get("mechanism");
                String username  = (String) sasl.get("username");
                String password  = (String) sasl.get("password");

                String jaasConfig = String.format(
                        "%s required username=\"%s\" password=\"%s\";",
                        loginModuleFor(mechanism), username, password
                );

                // Producer, consumer, and admin all inherit from spring.kafka.properties.*
                props.put("spring.kafka.properties.sasl.mechanism", mechanism);
                props.put("spring.kafka.properties.sasl.jaas.config", jaasConfig);

                // Streams has its own internal Kafka clients that need the same config
                props.put("spring.kafka.streams.properties.sasl.mechanism", mechanism);
                props.put("spring.kafka.streams.properties.sasl.jaas.config", jaasConfig);
            }

            ConfigurableEnvironment environment = event.getEnvironment();
            environment.getPropertySources().addFirst(
                    new MapPropertySource("cfKafkaProperties", props)
            );

        } catch (Exception e) {
            // Not on CF, no Kafka service bound, or malformed VCAP_SERVICES — silently fall through
            // to the defaults in application.properties.
        }
    }

    private CfService findKafkaService(CfEnv cfEnv) {
        for (String hint : new String[]{"kafka", "event-streams"}) {
            try { return cfEnv.findServiceByTag(hint); }   catch (Exception ignored) {}
            try { return cfEnv.findServiceByLabel(hint); } catch (Exception ignored) {}
        }
        return null;
    }

    private String loginModuleFor(String mechanism) {
        if (mechanism == null) return "org.apache.kafka.common.security.plain.PlainLoginModule";
        return switch (mechanism.toUpperCase()) {
            case "SCRAM-SHA-256", "SCRAM-SHA-512" ->
                    "org.apache.kafka.common.security.scram.ScramLoginModule";
            default ->
                    "org.apache.kafka.common.security.plain.PlainLoginModule";
        };
    }
}
