//! Endpoint HTTP minimo, de solo lectura, para que el dashboard consulte el estado
//! de un nodo. Responde cualquier GET con el JSON que arma `estado` y nada mas:
//! no hace falta un framework web para esto.

use std::future::Future;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

/// Puerto del endpoint de estado de una Sede (`1008<n>`).
pub fn puerto_estado_sede(sede_id: u32) -> u16 {
    10080 + sede_id as u16
}

/// Puerto del endpoint de estado de un ProcesadorPagos: su puerto publico + 1000.
pub fn puerto_estado_procesador(puerto_publico: u16) -> u16 {
    puerto_publico + 1000
}

pub async fn servir<F, Fut>(listener: TcpListener, estado: F)
where
    F: Fn() -> Fut + Clone + Send + 'static,
    Fut: Future<Output = String> + Send,
{
    loop {
        let Ok((mut socket, _)) = listener.accept().await else { continue };
        let estado = estado.clone();
        tokio::spawn(async move {
            let mut buf = [0u8; 1024];
            if socket.read(&mut buf).await.is_err() {
                return;
            }
            let cuerpo = estado().await;
            let respuesta = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nAccess-Control-Allow-Origin: *\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                cuerpo.len(),
                cuerpo
            );
            let _ = socket.write_all(respuesta.as_bytes()).await;
        });
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::AsyncReadExt;
    use tokio::net::TcpStream;

    #[tokio::test]
    async fn responde_el_json_con_cors() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(servir(listener, || async { "{\"ok\":true}".to_string() }));

        let mut stream = TcpStream::connect(addr).await.unwrap();
        stream.write_all(b"GET / HTTP/1.1\r\nHost: x\r\n\r\n").await.unwrap();
        let mut respuesta = String::new();
        stream.read_to_string(&mut respuesta).await.unwrap();

        assert!(respuesta.starts_with("HTTP/1.1 200 OK"));
        assert!(respuesta.contains("Access-Control-Allow-Origin: *"));
        assert!(respuesta.ends_with("{\"ok\":true}"));
    }
}
