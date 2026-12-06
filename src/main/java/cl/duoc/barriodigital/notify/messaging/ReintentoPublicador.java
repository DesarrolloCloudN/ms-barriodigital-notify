package cl.duoc.barriodigital.notify.messaging;

import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.stereotype.Component;

// Republica un mensaje fallido con error transitorio en su misma cola, incrementando el header
// "x-retry-count" para que el listener sepa cuántos intentos lleva. Usa el exchange por defecto
// ("") de RabbitMQ, que enruta por routing key = nombre de cola, así no hace falta conocer el
// exchange/routing key original de cada cola para reintentar.
@Component
public class ReintentoPublicador {

	public static final String HEADER_RETRY_COUNT = "x-retry-count";

	// Mismo valor que KafkaNames.RETRY_BACKOFF_MS en ms-barriodigital-kafkaconsumer: sin esta
	// espera, el reintento se reencola y redelivera casi instantáneamente (confirmado en prueba
	// local), lo que no demuestra una política de reintentos real.
	private static final long RETRY_BACKOFF_MS = 2000L;

	private final RabbitTemplate rabbitTemplate;

	public ReintentoPublicador(RabbitTemplate rabbitTemplate) {
		this.rabbitTemplate = rabbitTemplate;
	}

	public void reintentar(String nombreCola, String mensajeJson, int siguienteIntento) {
		esperarBackoff();
		rabbitTemplate.convertAndSend("", nombreCola, mensajeJson,
				mensaje -> {
					mensaje.getMessageProperties().setHeader(HEADER_RETRY_COUNT, siguienteIntento);
					return mensaje;
				});
	}

	private void esperarBackoff() {
		try {
			Thread.sleep(RETRY_BACKOFF_MS);
		} catch (InterruptedException ex) {
			Thread.currentThread().interrupt();
		}
	}

}
