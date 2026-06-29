use std::sync::mpsc::{Sender, channel};
use std::thread;

use crate::messages::{MensajeCuenta, RespuestaExtraccion};

pub fn crear_actor_cuenta(id: u32, saldo_inicial: f64) -> Sender<MensajeCuenta> {
    let (tx, rx) = channel::<MensajeCuenta>();

    thread::spawn(move || {
        let mut saldo = saldo_inicial;

        for mensaje in rx {
            match mensaje {
                MensajeCuenta::Depositar { monto } => {
                    saldo += monto;
                }
                MensajeCuenta::Extraer {
                    monto,
                    canal_respuesta,
                } => {
                    let respuesta = if saldo >= monto {
                        saldo -= monto;
                        RespuestaExtraccion::Exito
                    } else {
                        RespuestaExtraccion::FondosInsuficientes
                    };

                    let _ = canal_respuesta.send(respuesta);
                }
                MensajeCuenta::ConsultarSaldo { canal_respuesta } => {
                    let _ = canal_respuesta.send(saldo);
                }
            }
        }

        println!("Cuenta {id} finalizada");
    });

    tx
}
