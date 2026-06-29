use std::sync::mpsc::Sender;

pub enum MensajeCuenta {
    Depositar {
        monto: f64,
    },
    Extraer {
        monto: f64,
        canal_respuesta: Sender<RespuestaExtraccion>,
    },
    ConsultarSaldo {
        canal_respuesta: Sender<f64>,
    },
}

pub enum RespuestaExtraccion {
    Exito,
    FondosInsuficientes,
}

pub enum MensajeGestor {
    IniciarTransferencia {
        origen_id: u32,
        destino_id: u32,
        monto: f64,
    },
    ObtenerEstadisticas {
        canal_respuesta: Sender<(u32, u32)>,
    },
}
