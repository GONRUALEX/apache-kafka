/*package com.microservice.kafkaproviderspring.config;

import java.util.HashMap;
import java.util.Map;

import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.boot.context.annotation.Configurations;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;
import org.apache.kafka.common.config.TopicConfig;

@Configuration
public class KafkaTopicConfig {

	@Bean
	public NewTopic generateTopic() {
		
		Map<String, String> configurations = new HashMap<>();
		configurations.put(TopicConfig.CLEANUP_POLICY_CONFIG, TopicConfig.CLEANUP_POLICY_DELETE);//con delete el mensaje se borra pasado un tiempo, con compact se guarda el último
		configurations.put(TopicConfig.RETENTION_MS_CONFIG,"86400000"); //tiempo que guarda mesnaeje he puesto 1 dia, suele estar en -1 que siginifica que nunca se borra
		configurations.put(TopicConfig.SEGMENT_BYTES_CONFIG, "1073741824");//Tamaño máximo del segmento, ponemos 1 gb en bytes
		configurations.put(TopicConfig.MAX_MESSAGE_BYTES_CONFIG, "1048576");//tamaño maximo de mensje en bytes, ponemos 1mb por que kafka mete más info y es por defecto
		configurations.put(TopicConfig.MIN_IN_SYNC_REPLICAS_CONFIG, "1");//Cuantas replicas (copias de datos en otro broker) deben confirmar que han recibidoel mensaje nates de ok guardado, importante poner 2 minimo, se pone 1 por ejemplo
		configurations.put(TopicConfig.RETENTION_BYTES_CONFIG,"1073741824");//Tamaño máximo total que puede psera el topic por particiónantes de borrar mensjaes viejos, defecto -1 y se borra por tiempo, ponemos 1gb
		//TopicConfig.MIN_CLEANABLE_DIRTY_RATIO_CONFIG//SI usas CLENUP_POLICY_COMPACT cuando mandas u nmensaje con nullque en kafka significa borrar esa clave es cuanto tiempo guarda kafka esa marca de borrado antes de eliminarla, por defecto 1 dia
		//MIN_CLEANABLE_DIRTY_RATIO_CONFIG SI USAS COMPACT controla la frecuencia de compactación, el porcentaje de datos sucios necesarios en el log para que compactador limpie, por defecto 0.5(50%) limpiar frecuentement 0.1
		configurations.put(TopicConfig.SEGMENT_MS_CONFIG,"604800000");//Cierra archivo por tiempo, hemos puesto 7 d´´ias
		return TopicBuilder.name("Topic5")
				.partitions(2)
				.replicas(1)
				.configs(configurations).
				build();
	}
}**(/*/
