package cl.duoc.barriodigital.notify.messaging;

import cl.duoc.barriodigital.notify.config.RabbitMQNames;
import cl.duoc.barriodigital.notify.exception.ErrorTransitorioException;
import cl.duoc.barriodigital.notify.exception.EventoInvalidoException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;
import tools.jackson.databind.ObjectMapper;

import java.util.Set;

// Lógica compartida por los tres listeners: deserializar el mensaje, validarlo contra las reglas
// de negocio de la cola que lo recibe y determinar la acción operativa real que le corresponde
// (enviar email, generar ticket o certificado). Queda separada de la mecánica de ACK/NACK, que es
// propia de cada listener porque depende de su propio Channel.
@Component
public class MensajeProcesador {

	private static final Logger log = LoggerFactory.getLogger(MensajeProcesador.class);

	// Tope de reintentos para un error transitorio antes de derivar a la DLQ: mismo valor que
	// KafkaNames.RETRY_MAX_ATTEMPTS en ms-barriodigital-kafkaconsumer, por consistencia.
	public static final int MAX_REINTENTOS = 3;

	// tipoEvento que NotificacionPublisher (ms-barriodigital-requests) publica en cada cola.
	private static final Set<String> TIPOS_EMAIL_VALIDOS = Set.of("EMAIL_INGRESO", "EMAIL_RESOLUCION");
	private static final Set<String> TIPOS_CREW_VALIDOS = Set.of("CREW_TICKET");
	private static final Set<String> TIPOS_CERTIFICATE_VALIDOS = Set.of("CERTIFICADO_INGRESO", "CERTIFICADO_RESOLUCION");

	private final ObjectMapper objectMapper;

	public MensajeProcesador(ObjectMapper objectMapper) {
		this.objectMapper = objectMapper;
	}

	public NotificacionEvento leer(String mensajeJson) {
		return objectMapper.readValue(mensajeJson, NotificacionEvento.class);
	}

	// Valida el evento y devuelve la acción de negocio real que la cola debe ejecutar (antes el
	// procesamiento era solo demostrativo: un log.info y nada más). Lanza EventoInvalidoException
	// (no reintentable, va directo a la DLQ) cuando el dato de negocio está realmente mal
	// formado, y ErrorTransitorioException (sí reintentable) cuando se simula una falla.
	public String procesar(NotificacionEvento evento, String nombreCola) {
		log.info("Mensaje recibido / Queue: {} / tipoEvento: {} / eventId: {} / correlationId: {}",
				nombreCola, evento.tipoEvento(), evento.eventId(), evento.correlationId());

		dispararFallaSimuladaSiCorresponde(evento);

		Set<String> tiposValidos = tiposValidosPara(nombreCola);
		if (evento.tipoEvento() == null || !tiposValidos.contains(evento.tipoEvento())) {
			throw new EventoInvalidoException("tipoEvento inválido para " + nombreCola + ": " + evento.tipoEvento());
		}
		if (evento.tramiteId() == null || evento.vecinoNombre() == null || evento.vecinoNombre().isBlank()) {
			throw new EventoInvalidoException("Evento " + evento.tipoEvento() + " (eventId " + evento.eventId()
					+ ") no trae tramiteId/vecinoNombre");
		}

		String accion = switch (nombreCola) {
			case RabbitMQNames.QUEUE_EMAIL -> "enviar email a " + evento.vecinoNombre()
					+ " sobre el trámite " + evento.tramiteId() + " (" + evento.tipoEvento() + ")";
			case RabbitMQNames.QUEUE_CREW -> "generar ticket de visita en terreno para el trámite " + evento.tramiteId();
			case RabbitMQNames.QUEUE_CERTIFICATE -> "generar certificado para " + evento.vecinoNombre()
					+ " del trámite " + evento.tramiteId();
			default -> throw new EventoInvalidoException("Cola no reconocida por este procesador: " + nombreCola);
		};

		log.info("Procesamiento exitoso / acción ejecutada: {}", accion);
		return accion;
	}

	private Set<String> tiposValidosPara(String nombreCola) {
		return switch (nombreCola) {
			case RabbitMQNames.QUEUE_EMAIL -> TIPOS_EMAIL_VALIDOS;
			case RabbitMQNames.QUEUE_CREW -> TIPOS_CREW_VALIDOS;
			case RabbitMQNames.QUEUE_CERTIFICATE -> TIPOS_CERTIFICATE_VALIDOS;
			default -> throw new EventoInvalidoException("Cola no reconocida por este procesador: " + nombreCola);
		};
	}

	// Simula una falla transitoria (p.ej. un servicio externo caído): el equipo escribe esta
	// marca en la descripción del trámite para forzar, en vivo, el camino de reintentos -> DLQ
	// sin tocar código.
	private void dispararFallaSimuladaSiCorresponde(NotificacionEvento evento) {
		if (evento.descripcion() != null && evento.descripcion().contains(RabbitMQNames.MARCA_ERROR_FORZADO)) {
			throw new ErrorTransitorioException(
					"Error transitorio simulado (marca " + RabbitMQNames.MARCA_ERROR_FORZADO + ")");
		}
	}

}
