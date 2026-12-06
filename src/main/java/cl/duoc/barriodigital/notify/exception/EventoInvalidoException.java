package cl.duoc.barriodigital.notify.exception;

// Error de negocio irrecuperable: el evento no cumple las reglas de BarrioDigital (tipoEvento
// desconocido para la cola, campo obligatorio ausente, etc.). Los listeners lo tratan como NO
// reintentable: va directo a la DLQ, porque reintentar un dato mal formado no lo arregla.
public class EventoInvalidoException extends RuntimeException {

	public EventoInvalidoException(String mensaje) {
		super(mensaje);
	}

}
