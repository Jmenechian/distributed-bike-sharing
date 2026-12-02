//! Dashboard en vivo del cluster: sirve una pagina web y un `/api/estado` que junta
//! el estado de cada Sede y cada ProcesadorPagos (sus endpoints de estado HTTP).
//!
//! Uso: cargo run --bin dashboard [addr]      (por defecto 127.0.0.1:8000)
//! Toma las direcciones de los procesadores de PROCESADOR_PAGOS_ADDRS (o del .env)
//! y consulta las sedes 1 a 5.

use std::env;
use std::net::SocketAddr;
use std::time::Duration;

use matenmutex::utils::estado_http::{puerto_estado_procesador, puerto_estado_sede};
use serde_json::{json, Value};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::time::timeout;

const INDEX: &str = include_str!("index.html");
const ADDR_DEFAULT: &str = "127.0.0.1:8000";
const SEDES: std::ops::RangeInclusive<u32> = 1..=5;
const PROCESADORES_DEFAULT: &str = "127.0.0.1:9091,127.0.0.1:9092,127.0.0.1:9093,127.0.0.1:9094";
const TIMEOUT_CONSULTA: Duration = Duration::from_millis(700);

/// GET http://addr/ y devuelve el cuerpo parseado, o None si el nodo no responde.
async fn consultar(addr: SocketAddr) -> Option<Value> {
    timeout(TIMEOUT_CONSULTA, async {
        let mut stream = TcpStream::connect(addr).await.ok()?;
        stream.write_all(b"GET / HTTP/1.1\r\nHost: nodo\r\nConnection: close\r\n\r\n").await.ok()?;
        let mut respuesta = Vec::new();
        stream.read_to_end(&mut respuesta).await.ok()?;
        let texto = String::from_utf8_lossy(&respuesta);
        let (_, cuerpo) = texto.split_once("\r\n\r\n")?;
        serde_json::from_str(cuerpo).ok()
    })
    .await
    .ok()
    .flatten()
}

fn direcciones_procesadores() -> Vec<SocketAddr> {
    let lista = env::var("PROCESADOR_PAGOS_ADDRS").unwrap_or_else(|_| PROCESADORES_DEFAULT.to_string());
    lista
        .split(',')
        .filter_map(|a| a.trim().parse::<SocketAddr>().ok())
        .map(|a| SocketAddr::new(a.ip(), puerto_estado_procesador(a.port())))
        .collect()
}

async fn estado_cluster(procesadores: &[SocketAddr]) -> Value {
    let consultas_sedes = SEDES.map(|id| {
        let addr = SocketAddr::from(([127, 0, 0, 1], puerto_estado_sede(id)));
        async move { (id, consultar(addr).await) }
    });
    let consultas_procs = procesadores.iter().enumerate().map(|(i, addr)| {
        let addr = *addr;
        async move { (i as u32 + 1, consultar(addr).await) }
    });
    let (sedes, procs) = tokio::join!(
        futures::future::join_all(consultas_sedes),
        futures::future::join_all(consultas_procs)
    );
    let sedes: Vec<Value> = sedes
        .into_iter()
        .filter_map(|(id, estado)| estado.map(|e| (id, e)))
        .map(|(_, e)| e)
        .collect();
    let procs: Vec<Value> = procs
        .into_iter()
        .map(|(id, estado)| estado.unwrap_or_else(|| json!({ "procesador_id": id, "caido": true })))
        .collect();
    json!({ "sedes": sedes, "procesadores": procs })
}

async fn atender(mut socket: TcpStream, procesadores: Vec<SocketAddr>) {
    let mut buf = [0u8; 2048];
    let Ok(n) = socket.read(&mut buf).await else { return };
    let pedido = String::from_utf8_lossy(&buf[..n]);
    let ruta = pedido.split_whitespace().nth(1).unwrap_or("/");

    let (tipo, cuerpo) = if ruta.starts_with("/api/estado") {
        ("application/json", estado_cluster(&procesadores).await.to_string())
    } else {
        ("text/html; charset=utf-8", INDEX.to_string())
    };
    let respuesta = format!(
        "HTTP/1.1 200 OK\r\nContent-Type: {tipo}\r\nCache-Control: no-store\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{cuerpo}",
        cuerpo.len()
    );
    let _ = socket.write_all(respuesta.as_bytes()).await;
}

#[tokio::main]
async fn main() {
    dotenvy::dotenv().ok();
    let addr = env::args().nth(1).unwrap_or_else(|| ADDR_DEFAULT.to_string());
    let listener = match TcpListener::bind(&addr).await {
        Ok(l) => l,
        Err(e) => {
            eprintln!("No se pudo escuchar en {addr}: {e}");
            return;
        }
    };
    let procesadores = direcciones_procesadores();
    println!("Dashboard en http://{addr}");

    loop {
        if let Ok((socket, _)) = listener.accept().await {
            tokio::spawn(atender(socket, procesadores.clone()));
        }
    }
}
