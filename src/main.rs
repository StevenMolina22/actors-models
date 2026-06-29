use std::collections::HashMap;
use std::sync::mpsc::{Sender, channel};
use std::thread;

enum MensajeCuenta {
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

enum RespuestaExtraccion {
    Exito,
    FondosInsuficientes,
}

enum MensajeGestor {
    IniciarTransferencia {
        origen_id: u32,
        destino_id: u32,
        monto: f64,
    },
    ObtenerEstadisticas {
        canal_respuesta: Sender<(u32, u32)>,
    },
}

fn crear_actor_cuenta(id: u32, saldo_inicial: f64) -> Sender<MensajeCuenta> {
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

fn crear_gestor(cuentas: HashMap<u32, Sender<MensajeCuenta>>) -> Sender<MensajeGestor> {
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

fn elegir_cuenta(seed: u32, cantidad_cuentas: u32) -> u32 {
    (seed % cantidad_cuentas) + 1
}

fn main() {
    let cantidad_cuentas = 10;
    let cantidad_clientes = 100;
    let transferencias_por_cliente = 20;

    let mut cuentas = HashMap::new();
    let mut saldo_total_inicial = 0.0;

    for id in 1..=cantidad_cuentas {
        let saldo_inicial = 1_000.0 + f64::from(id * 100);
        saldo_total_inicial += saldo_inicial;
        cuentas.insert(id, crear_actor_cuenta(id, saldo_inicial));
    }

    let gestor = crear_gestor(cuentas.clone());
    let mut clientes = Vec::new();

    for cliente_id in 0..cantidad_clientes {
        let gestor_cliente = gestor.clone();

        clientes.push(thread::spawn(move || {
            for transferencia_id in 0..transferencias_por_cliente {
                let seed = cliente_id * 31 + transferencia_id * 17;
                let origen_id = elegir_cuenta(seed, cantidad_cuentas);
                let mut destino_id = elegir_cuenta(seed + 3, cantidad_cuentas);

                if origen_id == destino_id {
                    destino_id = elegir_cuenta(seed + 4, cantidad_cuentas);
                }

                let monto = 10.0 + f64::from(seed % 90);

                let _ = gestor_cliente.send(MensajeGestor::IniciarTransferencia {
                    origen_id,
                    destino_id,
                    monto,
                });
            }
        }));
    }

    for cliente in clientes {
        let _ = cliente.join();
    }

    let (stats_tx, stats_rx) = channel();
    let _ = gestor.send(MensajeGestor::ObtenerEstadisticas {
        canal_respuesta: stats_tx,
    });
    let (exitosas, fallidas) = stats_rx.recv().unwrap();

    let mut saldo_total_final = 0.0;

    for cuenta in cuentas.values() {
        let (saldo_tx, saldo_rx) = channel();
        let _ = cuenta.send(MensajeCuenta::ConsultarSaldo {
            canal_respuesta: saldo_tx,
        });
        saldo_total_final += saldo_rx.recv().unwrap();
    }

    println!("Transferencias exitosas: {exitosas}");
    println!("Transferencias fallidas: {fallidas}");
    println!("Saldo total inicial: {saldo_total_inicial}");
    println!("Saldo total final:   {saldo_total_final}");
}
