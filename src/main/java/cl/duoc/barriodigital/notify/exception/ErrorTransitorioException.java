package cl.duoc.barriodigital.notify.exception;

// Error transitorio simulado (p.ej. "el servicio externo no respondió"): a diferencia de
// EventoInvalidoException, SÍ es reintentable. Es el error que dispara la marca de prueba
// RabbitMQNames.MARCA_ERROR_FORZADO para demostrar en vivo el camino reintentos -> DLQ.
public class ErrorTransitorioException extends RuntimeException {

	public ErrorTransitorioException(String mensaje) {
		super(mensaje);
	}

}
