//! Estado de la Sede para el dashboard (ver `matenmutex::utils::estado_http`).

use actix::{Handler, Message, ResponseFuture};
use matenmutex::slot::EstadoSlotPersistido;
use serde_json::json;

use crate::Sede;

pub(crate) struct GetEstadoDashboard;

impl Message for GetEstadoDashboard {
    type Result = String;
}

impl Handler<GetEstadoDashboard> for Sede {
    type Result = ResponseFuture<String>;

    fn handle(&mut self, _msg: GetEstadoDashboard, _ctx: &mut Self::Context) -> Self::Result {
        let slots = self.slots.clone();
        let offline = *self.offline.lock().unwrap_or_else(|e| e.into_inner());
        let alquileres: Vec<_> = self.alquileres_activos.iter().map(|a| json!({
            "alquiler_id": a.alquiler_id,
            "bici_id": a.bici_id,
            "cliente_id": a.cliente_id,
            "estado": format!("{:?}", a.estado),
            "deadline_ts": a.deadline_devolucion_ts,
        })).collect();
        let notificaciones: Vec<_> = self.notificaciones_pendientes.iter().map(|n| json!({
            "alquiler_id": n.alquiler_id,
            "bici_id": n.bici_id,
            "sede_origen_id": n.sede_origen_id,
        })).collect();
        let pares: Vec<_> = self.sedes_conocidas.iter().map(|s| json!({
            "sede_id": s.sede_id,
            "conectada": s.conectada,
            "slots_disponibles": s.slots_disponibles,
        })).collect();
        let base = json!({
            "sede_id": self.sede_id,
            "coords": [self.coords.0, self.coords.1],
            "online": !offline,
            "alquileres_activos": alquileres,
            "notificaciones_pendientes": notificaciones,
            "pagos_pendientes": self.pagos_pendientes.len(),
            "sedes_conocidas": pares,
        });

        Box::pin(async move {
            let estados = Sede::snapshot_slots(&slots).await.unwrap_or_default();
            let slots: Vec<_> = estados.into_iter().map(|e| match e {
                EstadoSlotPersistido::Vacio => json!({ "estado": "Vacio" }),
                EstadoSlotPersistido::Disponible { bici_id } => json!({ "estado": "Disponible", "bici_id": bici_id }),
                EstadoSlotPersistido::Reservado { bici_id } => json!({ "estado": "Reservado", "bici_id": bici_id }),
            }).collect();
            let mut estado = base;
            estado["slots"] = json!(slots);
            estado.to_string()
        })
    }
}
