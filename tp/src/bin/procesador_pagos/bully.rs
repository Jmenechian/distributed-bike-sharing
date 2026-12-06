use std::collections::HashMap;
use std::net::{IpAddr, SocketAddr};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use matenmutex::log;
use matenmutex::messages::procesadores::MsgProcesador;
use tokio::time::interval;

use crate::{addr_de_id, id_de_addr, ProcesadorPagos};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum RolActual {
    Lider,
    Candidato,
    Replica { lider_id: u32 },
}

pub(crate) fn formato_etiqueta(rol_actual: &Mutex<RolActual>, procesador_id: u32) -> String {
    let nombre = match rol_actual.lock() {
        Ok(rol) => match *rol {
            RolActual::Lider => "LIDER",
            RolActual::Candidato => "CANDIDATO",
            RolActual::Replica { .. } => "REPLICA",
        },
        Err(_) => "NODO",
    };
    format!("{} {}", nombre, procesador_id)
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(crate) enum EstadoNodo {
    Vivo,
    Caido,
}

pub(crate) struct InfoNodo {
    pub(crate) ultimo_visto: Instant,
    pub(crate) estado: EstadoNodo,
}

pub(crate) fn peers_con_id_mayor(peers: &[SocketAddr], mi_id: u32) -> Vec<SocketAddr> {
    peers
        .iter()
        .copied()
        .filter(|addr| id_de_addr(addr) > mi_id)
        .collect()
}

pub(crate) fn objetivos_para_rol(rol: RolActual, peers: &[SocketAddr], ip: IpAddr) -> Vec<SocketAddr> {
    match rol {
        RolActual::Lider => peers.to_vec(),
        RolActual::Replica { lider_id } => vec![addr_de_id(lider_id, ip)],
        RolActual::Candidato => Vec::new(),
    }
}

pub(crate) fn reconciliar_y_detectar(
    mapa: &mut HashMap<SocketAddr, InfoNodo>,
    objetivos: &[SocketAddr],
    ahora: Instant,
    timeout: Duration,
) -> Vec<(SocketAddr, EstadoNodo)> {
    for objetivo in objetivos {
        mapa.entry(*objetivo)
            .or_insert(InfoNodo { ultimo_visto: ahora, estado: EstadoNodo::Vivo });
    }
    mapa.retain(|addr, _| objetivos.contains(addr));

    let mut cambios = Vec::new();
    for (addr, info) in mapa.iter_mut() {
        let vencido = ahora.duration_since(info.ultimo_visto) > timeout;
        let nuevo_estado = if vencido { EstadoNodo::Caido } else { EstadoNodo::Vivo };
        if nuevo_estado != info.estado {
            info.estado = nuevo_estado;
            cambios.push((*addr, nuevo_estado));
        }
    }
    cambios
}

#[derive(Debug, PartialEq, Eq)]
pub(crate) enum AccionHeartbeat {
    Ignorar,
    Adoptar,
    Pelear,
}

/// Que hacer al recibir el heartbeat de un nodo que dice ser lider.
pub(crate) fn decidir_ante_heartbeat_de_lider(
    rol: RolActual,
    mi_id: u32,
    lider_emisor: u32,
    lider_caido: impl Fn(u32) -> bool,
) -> AccionHeartbeat {
    match rol {
        RolActual::Candidato => AccionHeartbeat::Ignorar,
        RolActual::Lider if lider_emisor > mi_id => AccionHeartbeat::Adoptar,
        RolActual::Lider => AccionHeartbeat::Ignorar,
        RolActual::Replica { .. } if lider_emisor < mi_id => AccionHeartbeat::Pelear,
        RolActual::Replica { lider_id } if lider_emisor == lider_id => AccionHeartbeat::Ignorar,
        RolActual::Replica { lider_id } if lider_emisor > lider_id || lider_caido(lider_id) => AccionHeartbeat::Adoptar,
        RolActual::Replica { .. } => AccionHeartbeat::Ignorar,
    }
}

impl ProcesadorPagos {
    pub(crate) fn etiqueta(&self) -> String {
        formato_etiqueta(&self.rol_actual, self.procesador_id)
    }

    pub(crate) fn rol(&self) -> Option<RolActual> {
        match self.rol_actual.lock() {
            Ok(rol) => Some(*rol),
            Err(e) => {
                log!("[NODO {}]: Mutex de rol_actual envenenado: {}", self.procesador_id, e);
                None
            }
        }
    }

    pub(crate) fn set_rol(&self, nuevo: RolActual) {
        match self.rol_actual.lock() {
            Ok(mut rol) => *rol = nuevo,
            Err(e) => log!("[NODO {}]: Mutex de rol_actual envenenado: {}", self.procesador_id, e),
        }
    }

    /// Un lider manda heartbeats a todos. Si el emisor tiene id mayor que el
    /// lider que conozco (o mi lider esta caido), lo adopto. Si tiene id menor
    /// que el mio, Bully dice que tengo que pelear la eleccion.
    fn reconciliar_con_lider_por_heartbeat(nodo: &Arc<Self>, lider_emisor: u32) {
        let mi_lider_caido = |lider_id: u32| !nodo.esta_vivo(addr_de_id(lider_id, nodo.ip));
        let rol = match nodo.rol() {
            Some(rol) => rol,
            None => return,
        };
        let accion = decidir_ante_heartbeat_de_lider(rol, nodo.procesador_id, lider_emisor, mi_lider_caido);
        match accion {
            AccionHeartbeat::Ignorar => {}
            AccionHeartbeat::Adoptar => {
                nodo.set_rol(RolActual::Replica { lider_id: lider_emisor });
                log!("[NODO {}]: heartbeat del lider {}: lo adopto como mi lider", nodo.procesador_id, lider_emisor);
                tokio::spawn(nodo.clone().sincronizar_con(addr_de_id(lider_emisor, nodo.ip)));
            }
            AccionHeartbeat::Pelear => {
                log!("[NODO {}]: el lider {} tiene id menor al mio: inicio una eleccion", nodo.procesador_id, lider_emisor);
                Self::lanzar_eleccion(nodo);
            }
        }
    }

    pub(crate) fn esta_vivo(&self, addr: SocketAddr) -> bool {
        match self.liveness.lock() {
            Ok(mapa) => mapa.get(&addr).is_none_or(|info| info.estado == EstadoNodo::Vivo),
            Err(_) => true,
        }
    }

    /// Al arrancar (o al volver de una caida) un nodo no confia en el rol de su
    /// config: corre una eleccion, como pide Bully para un nodo que se recupera.
    pub(crate) fn eleccion_inicial(nodo: &Arc<Self>) {
        nodo.set_rol(RolActual::Candidato);
        log!("[{}]: Arranco: inicio una eleccion (bully)", nodo.etiqueta());
        tokio::spawn(nodo.clone().correr_eleccion());
    }

    fn intentar_pasar_a_candidato(&self) -> bool {
        match self.rol_actual.lock() {
            Ok(mut rol) => {
                if matches!(*rol, RolActual::Replica { .. }) {
                    *rol = RolActual::Candidato;
                    true
                } else {
                    false
                }
            }
            Err(e) => {
                log!("[NODO {}]: Mutex de rol_actual envenenado: {}", self.procesador_id, e);
                false
            }
        }
    }

    fn recibio_ok(&self) -> bool {
        match self.recibio_ok.lock() {
            Ok(flag) => *flag,
            Err(e) => {
                log!("[NODO {}]: Mutex de recibio_ok envenenado: {}", self.procesador_id, e);
                false
            }
        }
    }

    fn set_recibio_ok(&self, valor: bool) {
        match self.recibio_ok.lock() {
            Ok(mut flag) => *flag = valor,
            Err(e) => log!("[NODO {}]: Mutex de recibio_ok envenenado: {}", self.procesador_id, e),
        }
    }

    fn objetivos_heartbeat(&self) -> Vec<SocketAddr> {
        match self.rol() {
            Some(rol) => objetivos_para_rol(rol, &self.peers, self.ip),
            None => Vec::new(),
        }
    }

    pub(crate) async fn heartbeat_loop(self: Arc<Self>) {
        let mut ticker = interval(self.tiempos.heartbeat);
        loop {
            ticker.tick().await;
            let es_lider = matches!(self.rol(), Some(RolActual::Lider));
            let msg = MsgProcesador::Heartbeat { procesador_id: self.procesador_id, es_lider };
            self.enviar_a(&self.objetivos_heartbeat(), &msg).await;
        }
    }

    pub(crate) async fn monitor_loop(self: Arc<Self>) {
        let mut ticker = interval(self.tiempos.monitor);
        loop {
            ticker.tick().await;
            let ahora = Instant::now();
            let etiqueta = self.etiqueta();
            let objetivos = self.objetivos_heartbeat();
            let transiciones = self.revisar_liveness(&objetivos, &etiqueta, ahora);
            for (addr, estado) in transiciones {
                match estado {
                    EstadoNodo::Caido => {
                        log!(
                            "[{}]: Procesador en {} se considera CAIDO (sin noticias hace mas de {}s)",
                            etiqueta, addr, self.tiempos.liveness_timeout.as_secs()
                        );
                        Self::handlear_caida(&self, &etiqueta, addr);
                    }
                    EstadoNodo::Vivo => {
                        log!("[{}]: Procesador en {} volvio a estar VIVO", etiqueta, addr);
                        if matches!(self.rol(), Some(RolActual::Lider)) {
                            // Pudo haberse perdido commits mientras estaba caido.
                            tokio::spawn(self.clone().sincronizar_con(addr));
                        }
                    }
                }
            }
        }
    }

    pub(crate) fn peers_vivos(&self) -> Vec<SocketAddr> {
        let mapa = match self.liveness.lock() {
            Ok(mapa) => mapa,
            Err(_) => return self.peers.clone(),
        };
        self.peers
            .iter()
            .copied()
            .filter(|addr| mapa.get(addr).is_none_or(|info| info.estado == EstadoNodo::Vivo))
            .collect()
    }

    fn revisar_liveness(
        &self,
        objetivos: &[SocketAddr],
        etiqueta: &str,
        ahora: Instant,
    ) -> Vec<(SocketAddr, EstadoNodo)> {
        let mut mapa = match self.liveness.lock() {
            Ok(mapa) => mapa,
            Err(e) => {
                log!("[{}]: Mutex de liveness envenenado: {}", etiqueta, e);
                return Vec::new();
            }
        };
        reconciliar_y_detectar(&mut mapa, objetivos, ahora, self.tiempos.liveness_timeout)
    }

    fn actualizar_liveness(&self, etiqueta: &str, from: SocketAddr) {
        match self.liveness.lock() {
            Ok(mut mapa) => {
                mapa.entry(from)
                    .and_modify(|info| info.ultimo_visto = Instant::now())
                    .or_insert(InfoNodo { ultimo_visto: Instant::now(), estado: EstadoNodo::Vivo });
            }
            Err(e) => {
                log!("[{}]: Mutex de liveness envenenado: {}", etiqueta, e);
            }
        }
    }

    fn handlear_caida(nodo: &Arc<Self>, etiqueta: &str, addr: SocketAddr) {
        let id_caido = id_de_addr(&addr);
        let es_mi_lider = matches!(
            nodo.rol(),
            Some(RolActual::Replica { lider_id }) if lider_id == id_caido
        );
        if es_mi_lider {
            log!("[{}]: El lider {} cayo", etiqueta, id_caido);
            Self::lanzar_eleccion(nodo);
        }
    }

    pub(crate) async fn recv_loop(self: Arc<Self>) -> Result<(), Box<dyn std::error::Error>> {
        let mut buf = [0u8; 1024];
        loop {
            match self.socket.recv_from(&mut buf).await {
                Ok((size, from)) => {
                    match serde_json::from_slice::<MsgProcesador>(&buf[..size]) {
                        Ok(msg) => {
                            Self::handle_msg(&self, from, msg).await;
                        }
                        Err(e) => {
                            log!("[{}]: Mensaje invalido de {}: {}", self.etiqueta(), from, e);
                        }
                    }
                }
                Err(e) => {
                    log!("[{}]: Fallo al recibir datagrama: {}", self.etiqueta(), e);
                }
            }
        }
    }

    async fn handle_msg(nodo: &Arc<Self>, from: SocketAddr, msg: MsgProcesador) {
        let etiqueta = nodo.etiqueta();
        log!("[{}]: Mensaje recibido de {}: {:?}", etiqueta, from, msg);

        nodo.actualizar_liveness(&etiqueta, from);

        match msg {
            MsgProcesador::Heartbeat { procesador_id: emisor_id, es_lider } => {
                if es_lider {
                    Self::reconciliar_con_lider_por_heartbeat(nodo, emisor_id);
                }
                nodo.enviar_heartbeat_ack(from).await;
            }
            MsgProcesador::HeartbeatAck { procesador_id: emisor_id } => {
                log!(
                    "[{}]: HeartbeatAck recibido del procesador {} ({})",
                    etiqueta, emisor_id, from
                );
            }
            MsgProcesador::Eleccion { .. } => {
                Self::handlear_eleccion(nodo, from).await;
            }
            MsgProcesador::Ok { procesador_id: emisor_id } => {
                log!("[{}]: Ok de {} ({}): hay un nodo mayor vivo", etiqueta, emisor_id, from);
                nodo.set_recibio_ok(true);
            }
            MsgProcesador::Coordinador { lider_id } => {
                Self::handlear_coordinador(nodo, &etiqueta, from, lider_id).await;
            }
        }
    }

    /// Un nodo con id menor al mio no puede ser lider: en vez de aceptarlo,
    /// lo "bulleo" (si soy lider le reafirmo que lo soy, si no peleo la eleccion).
    async fn handlear_coordinador(nodo: &Arc<Self>, etiqueta: &str, from: SocketAddr, lider_id: u32) {
        if lider_id >= nodo.procesador_id {
            log!("[{}]: Coordinador: el nuevo lider es {} ({})", etiqueta, lider_id, from);
            let anterior = nodo.rol();
            nodo.set_rol(RolActual::Replica { lider_id });
            if anterior != Some(RolActual::Replica { lider_id }) {
                tokio::spawn(nodo.clone().sincronizar_con(addr_de_id(lider_id, nodo.ip)));
            }
            return;
        }
        log!("[{}]: Coordinador de {} ignorado: tengo id mayor", etiqueta, lider_id);
        match nodo.rol() {
            Some(RolActual::Lider) => {
                let coordinador = MsgProcesador::Coordinador { lider_id: nodo.procesador_id };
                nodo.enviar_a(&[from], &coordinador).await;
            }
            Some(RolActual::Replica { .. }) => Self::lanzar_eleccion(nodo),
            _ => {}
        }
    }

    async fn enviar_heartbeat_ack(&self, from: SocketAddr) {
        let ack = MsgProcesador::HeartbeatAck { procesador_id: self.procesador_id };
        self.enviar_a(&[from], &ack).await;
    }

    fn peers_mayores(&self) -> Vec<SocketAddr> {
        peers_con_id_mayor(&self.peers, self.procesador_id)
    }

    fn lanzar_eleccion(nodo: &Arc<Self>) {
        if nodo.intentar_pasar_a_candidato() {
            log!("[{}]: Inicio una eleccion (bully)", nodo.etiqueta());
            tokio::spawn(nodo.clone().correr_eleccion());
        }
    }

    async fn correr_eleccion(self: Arc<Self>) {
        loop {
            self.set_recibio_ok(false);

            let mayores = self.peers_mayores();
            if mayores.is_empty() {
                self.proclamarse_lider().await;
                return;
            }

            let eleccion = MsgProcesador::Eleccion { procesador_id: self.procesador_id };
            self.enviar_a(&mayores, &eleccion).await;

            tokio::time::sleep(self.tiempos.espera_ok).await;
            if !matches!(self.rol(), Some(RolActual::Candidato)) {
                return;
            }
            if !self.recibio_ok() {
                self.proclamarse_lider().await;
                return;
            }

            tokio::time::sleep(self.tiempos.espera_coordinador).await;
            if !matches!(self.rol(), Some(RolActual::Candidato)) {
                return;
            }
            log!("[{}]: No llego Coordinador a tiempo, reinicio la eleccion", self.etiqueta());
        }
    }

    pub(crate) async fn proclamarse_lider(&self) {
        self.set_rol(RolActual::Lider);
        log!("[{}]: Gane la eleccion: me proclamo LIDER", self.etiqueta());
        let coordinador = MsgProcesador::Coordinador { lider_id: self.procesador_id };
        self.enviar_a(&self.peers, &coordinador).await;
        self.sincronizar_con_todos().await;
        self.recuperar_transacciones_huerfanas().await;
    }

    async fn handlear_eleccion(nodo: &Arc<Self>, from: SocketAddr) {
        let ok = MsgProcesador::Ok { procesador_id: nodo.procesador_id };
        nodo.enviar_a(&[from], &ok).await;

        match nodo.rol() {
            Some(RolActual::Lider) => {
                let coordinador = MsgProcesador::Coordinador { lider_id: nodo.procesador_id };
                nodo.enviar_a(&[from], &coordinador).await;
            }
            Some(RolActual::Replica { .. }) => {
                Self::lanzar_eleccion(nodo);
            }
            _ => {}
        }
    }

    pub(crate) async fn enviar_a(&self, destinos: &[SocketAddr], msg: &MsgProcesador) {
        let etiqueta = self.etiqueta();
        let payload = match serde_json::to_vec(msg) {
            Ok(payload) => payload,
            Err(e) => {
                log!("[{}]: Error serializando {:?}: {}", etiqueta, msg, e);
                return;
            }
        };
        for destino in destinos {
            match self.socket.send_to(&payload, destino).await {
                Ok(_) => log!("[{}]: {:?} enviado a {}", etiqueta, msg, destino),
                Err(e) => log!("[{}]: Error enviando {:?} a {}: {}", etiqueta, msg, destino, e),
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_helpers::*;
    use std::time::Duration;

    #[test]
    fn test_peers_con_id_mayor_filtra_los_mayores() {
        let peers = vec![addr(1), addr(3), addr(4)];
        assert_eq!(peers_con_id_mayor(&peers, 2), vec![addr(3), addr(4)]);
    }

    #[test]
    fn test_peers_con_id_mayor_vacio_para_el_de_mayor_id() {
        let peers = vec![addr(1), addr(2), addr(3)];
        assert!(peers_con_id_mayor(&peers, 4).is_empty());
    }

    #[test]
    fn test_objetivos_de_lider_son_todos_los_peers() {
        let peers = vec![addr(2), addr(3), addr(4)];
        assert_eq!(objetivos_para_rol(RolActual::Lider, &peers, ip()), peers);
    }

    #[test]
    fn test_objetivos_de_replica_es_solo_su_lider() {
        let peers = vec![addr(1), addr(2), addr(3)];
        let objetivos = objetivos_para_rol(RolActual::Replica { lider_id: 1 }, &peers, ip());
        assert_eq!(objetivos, vec![addr(1)]);
    }

    #[test]
    fn test_objetivos_de_candidato_es_vacio() {
        let peers = vec![addr(1), addr(2)];
        assert!(objetivos_para_rol(RolActual::Candidato, &peers, ip()).is_empty());
    }

    #[test]
    fn test_reconciliar_siembra_objetivo_nuevo_sin_transicion() {
        let mut mapa = HashMap::new();
        let cambios = reconciliar_y_detectar(&mut mapa, &[addr(2)], Instant::now(), Duration::from_secs(3));
        assert!(cambios.is_empty());
        assert!(mapa.contains_key(&addr(2)));
    }

    #[test]
    fn test_reconciliar_detecta_caido_una_sola_vez() {
        let timeout = Duration::from_secs(3);
        let t0 = Instant::now();
        let mut mapa = HashMap::new();
        mapa.insert(addr(2), InfoNodo { ultimo_visto: t0, estado: EstadoNodo::Vivo });

        let ahora = t0 + Duration::from_secs(10);
        let cambios = reconciliar_y_detectar(&mut mapa, &[addr(2)], ahora, timeout);
        assert_eq!(cambios, vec![(addr(2), EstadoNodo::Caido)]);

        let cambios = reconciliar_y_detectar(&mut mapa, &[addr(2)], ahora, timeout);
        assert!(cambios.is_empty());
    }

    #[test]
    fn test_reconciliar_detecta_recuperacion() {
        let ahora = Instant::now();
        let mut mapa = HashMap::new();
        mapa.insert(addr(2), InfoNodo { ultimo_visto: ahora, estado: EstadoNodo::Caido });
        let cambios = reconciliar_y_detectar(&mut mapa, &[addr(2)], ahora, Duration::from_secs(3));
        assert_eq!(cambios, vec![(addr(2), EstadoNodo::Vivo)]);
    }

    #[test]
    fn test_reconciliar_da_de_baja_lo_que_dejo_de_ser_objetivo() {
        let ahora = Instant::now();
        let mut mapa = HashMap::new();
        mapa.insert(addr(3), InfoNodo { ultimo_visto: ahora, estado: EstadoNodo::Vivo });
        reconciliar_y_detectar(&mut mapa, &[addr(2)], ahora, Duration::from_secs(3));
        assert!(!mapa.contains_key(&addr(3)));
        assert!(mapa.contains_key(&addr(2)));
    }

    #[test]
    fn test_heartbeat_de_lider_mayor_destrona_al_lider_actual() {
        let accion = decidir_ante_heartbeat_de_lider(RolActual::Lider, 2, 4, |_| false);
        assert_eq!(accion, AccionHeartbeat::Adoptar);
    }

    #[test]
    fn test_replica_adopta_nuevo_lider_si_el_suyo_esta_caido() {
        // Replica 2 seguia al 4, que murio; el 3 gano la eleccion pero su Coordinador se perdio.
        let accion = decidir_ante_heartbeat_de_lider(RolActual::Replica { lider_id: 4 }, 2, 3, |id| id == 4);
        assert_eq!(accion, AccionHeartbeat::Adoptar);
    }

    #[test]
    fn test_replica_no_adopta_lider_menor_si_el_suyo_esta_vivo() {
        let accion = decidir_ante_heartbeat_de_lider(RolActual::Replica { lider_id: 4 }, 2, 3, |_| false);
        assert_eq!(accion, AccionHeartbeat::Ignorar);
    }

    #[test]
    fn test_replica_con_id_mayor_al_lider_pelea_la_eleccion() {
        let accion = decidir_ante_heartbeat_de_lider(RolActual::Replica { lider_id: 4 }, 3, 1, |_| false);
        assert_eq!(accion, AccionHeartbeat::Pelear);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn test_nodo_que_revive_no_se_cree_lider_por_su_config() {
        use tokio::time::sleep;

        let n2 = nodo_de_prueba_con_peers(42, &[41, 42, 43], RolActual::Replica { lider_id: 43 }).await;
        let n3 = nodo_de_prueba_con_peers(43, &[41, 42, 43], RolActual::Lider).await;
        let _h2 = spawn_loops(&n2);
        let _h3 = spawn_loops(&n3);

        // El 41 vuelve con un config que dice "Lider", pero hay nodos mayores vivos.
        let n1 = nodo_de_prueba_con_peers(41, &[41, 42, 43], RolActual::Lider).await;
        let _h1 = spawn_loops(&n1);
        ProcesadorPagos::eleccion_inicial(&n1);
        sleep(Duration::from_secs(4)).await;

        assert_eq!(rol_de(&n1), RolActual::Replica { lider_id: 43 });
        assert_eq!(rol_de(&n3), RolActual::Lider);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn test_coordinador_de_un_id_menor_es_rechazado() {
        use tokio::time::sleep;

        let n1 = nodo_de_prueba_con_peers(51, &[51, 52], RolActual::Replica { lider_id: 52 }).await;
        let n2 = nodo_de_prueba_con_peers(52, &[51, 52], RolActual::Lider).await;
        let _h1 = spawn_loops(&n1);
        let _h2 = spawn_loops(&n2);

        // El 51 se proclama lider por error: el 52 no debe subordinarse.
        n1.proclamarse_lider().await;
        sleep(Duration::from_secs(3)).await;

        assert_eq!(rol_de(&n2), RolActual::Lider);
        assert_eq!(rol_de(&n1), RolActual::Replica { lider_id: 52 });
    }

    #[test]
    fn test_formato_etiqueta_segun_rol() {
        assert_eq!(formato_etiqueta(&Mutex::new(RolActual::Lider), 4), "LIDER 4");
        assert_eq!(formato_etiqueta(&Mutex::new(RolActual::Candidato), 2), "CANDIDATO 2");
        assert_eq!(formato_etiqueta(&Mutex::new(RolActual::Replica { lider_id: 1 }), 2), "REPLICA 2");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn test_elige_y_reelige_al_de_mayor_id_en_cascada() {
        use tokio::time::sleep;

        let n1 = nodo_de_prueba(1, 4, RolActual::Lider).await;
        let n2 = nodo_de_prueba(2, 4, RolActual::Replica { lider_id: 1 }).await;
        let n3 = nodo_de_prueba(3, 4, RolActual::Replica { lider_id: 1 }).await;
        let n4 = nodo_de_prueba(4, 4, RolActual::Replica { lider_id: 1 }).await;

        let h1 = spawn_loops(&n1);
        let h2 = spawn_loops(&n2);
        let h3 = spawn_loops(&n3);
        let h4 = spawn_loops(&n4);

        sleep(Duration::from_secs(3)).await;

        // Cae el líder 1.
        matar(&h1);
        sleep(Duration::from_secs(8)).await;

        assert_eq!(rol_de(&n4), RolActual::Lider, "el de mayor id (4) debe ganar");
        assert_eq!(rol_de(&n2), RolActual::Replica { lider_id: 4 });
        assert_eq!(rol_de(&n3), RolActual::Replica { lider_id: 4 });

        // Cae el nuevo líder 4: re-elección al 3.
        matar(&h4);
        sleep(Duration::from_secs(8)).await;

        assert_eq!(rol_de(&n3), RolActual::Lider, "tras caer el 4, gana el 3");
        assert_eq!(rol_de(&n2), RolActual::Replica { lider_id: 3 });

        matar(&h2);
        matar(&h3);
    }
}
