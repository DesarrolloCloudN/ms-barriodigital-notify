package cl.duoc.barriodigital.notify.listener;

import cl.duoc.barriodigital.notify.config.RabbitMQNames;
import cl.duoc.barriodigital.notify.exception.EventoInvalidoException;
import cl.duoc.barriodigital.notify.messaging.MensajeProcesador;
import cl.duoc.barriodigital.notify.messaging.NotificacionEvento;
import cl.duoc.barriodigital.notify.messaging.ReintentoPublicador;
import com.rabbitmq.client.Channel;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.amqp.rabbit.annotation.RabbitListener;
import org.springframework.amqp.support.AmqpHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.stereotype.Component;

import java.io.IOException;

// Notificaciones por email/push al vecino (cola q.cmd.email).
@Component
public class EmailNotificationListener {

	private static final Logger log = LoggerFactory.getLogger(EmailNotificationListener.class);

	private final MensajeProcesador mensajeProcesador;
	private final ReintentoPublicador reintentoPublicador;

	public EmailNotificationListener(MensajeProcesador mensajeProcesador, ReintentoPublicador reintentoPublicador) {
		this.mensajeProcesador = mensajeProcesador;
		this.reintentoPublicador = reintentoPublicador;
	}

	@RabbitListener(queues = RabbitMQNames.QUEUE_EMAIL)
	public void recibir(String mensajeJson, Channel channel,
			@Header(AmqpHeaders.DELIVERY_TAG) long deliveryTag,
			@Header(name = ReintentoPublicador.HEADER_RETRY_COUNT, required = false) Integer retryCount) throws IOException {
		try {
			NotificacionEvento evento = mensajeProcesador.leer(mensajeJson);
			mensajeProcesador.procesar(evento, RabbitMQNames.QUEUE_EMAIL);
			channel.basicAck(deliveryTag, false);
			log.info("ACK enviado");
		} catch (EventoInvalidoException ex) {
			log.error("ERROR no recuperable: {}", ex.getMessage());
			channel.basicNack(deliveryTag, false, false);
			log.warn("NACK enviado (sin reintento), mensaje derivado a {}", RabbitMQNames.QUEUE_EMAIL_DLQ);
		} catch (Exception ex) {
			log.error("ERROR transitorio: {}", ex.getMessage());
			int siguienteIntento = (retryCount == null ? 0 : retryCount) + 1;
			if (siguienteIntento <= MensajeProcesador.MAX_REINTENTOS) {
				// Se publica la copia con el contador incrementado ANTES de confirmar la
				// original: si el republish fallara, la original sigue sin ACK y Rabbit la
				// redelivera, en vez de perderla.
				reintentoPublicador.reintentar(RabbitMQNames.QUEUE_EMAIL, mensajeJson, siguienteIntento);
				channel.basicAck(deliveryTag, false);
				log.warn("Reintento {}/{} programado", siguienteIntento, MensajeProcesador.MAX_REINTENTOS);
			} else {
				channel.basicNack(deliveryTag, false, false);
				log.warn("Reintentos agotados, mensaje derivado a {}", RabbitMQNames.QUEUE_EMAIL_DLQ);
			}
		}
	}

}
