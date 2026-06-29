mod account;
mod manager;
mod messages;

use std::collections::HashMap;
use std::sync::mpsc::channel;
use std::thread;

use account::crear_actor_cuenta;
use manager::crear_gestor;
use messages::{MensajeCuenta, MensajeGestor};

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
