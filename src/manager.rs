use std::collections::HashMap;
use std::sync::mpsc::{Sender, channel};
use std::thread;

use crate::messages::{MensajeCuenta, MensajeGestor, RespuestaExtraccion};

pub fn crear_gestor(cuentas: HashMap<u32, Sender<MensajeCuenta>>) -> Sender<MensajeGestor> {
    let (tx, rx) = channel::<MensajeGestor>();

    thread::spawn(move || {
        let mut exitosas = 0;
        let mut fallidas = 0;

        for mensaje in rx {
            match mensaje {
                MensajeGestor::IniciarTransferencia {
                    origen_id,
                    destino_id,
                    monto,
                } => {
                    let Some(cuenta_origen) = cuentas.get(&origen_id) else {
                        fallidas += 1;
                        continue;
                    };

                    let Some(cuenta_destino) = cuentas.get(&destino_id) else {
                        fallidas += 1;
                        continue;
                    };

                    let (respuesta_tx, respuesta_rx) = channel::<RespuestaExtraccion>();

                    let envio_ok = cuenta_origen
                        .send(MensajeCuenta::Extraer {
                            monto,
                            canal_respuesta: respuesta_tx,
                        })
                        .is_ok();

                    if !envio_ok {
                        fallidas += 1;
                        continue;
                    }

                    match respuesta_rx.recv() {
                        Ok(RespuestaExtraccion::Exito) => {
                            let _ = cuenta_destino.send(MensajeCuenta::Depositar { monto });
                            exitosas += 1;
                        }
                        Ok(RespuestaExtraccion::FondosInsuficientes) | Err(_) => {
                            fallidas += 1;
                        }
                    }
                }
                MensajeGestor::ObtenerEstadisticas { canal_respuesta } => {
                    let _ = canal_respuesta.send((exitosas, fallidas));
                }
            }
        }
    });

    tx
}
