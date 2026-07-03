# Actors Models

Proyecto sencillo en Rust que simula transferencias bancarias concurrentes usando el modelo de actores.

Cada cuenta corre en su propio hilo y recibe mensajes para depositar, extraer o consultar saldo. Un gestor coordina las transferencias entre cuentas y registra cuantas operaciones fueron exitosas o fallidas.

## Requisitos

- Rust
- Cargo

## Ejecutar

```bash
cargo run
```

El programa crea varias cuentas, lanza clientes concurrentes que realizan transferencias y al final muestra:

- Transferencias exitosas
- Transferencias fallidas
- Saldo total inicial
- Saldo total final

## Estructura

```text
src/
  main.rs      # Punto de entrada y simulacion
  account.rs   # Actor de cuenta bancaria
  manager.rs   # Gestor de transferencias
  messages.rs  # Mensajes usados entre actores
raw/           # Material e informes relacionados
```

## Verificacion

Para comprobar que el proyecto compila:

```bash
cargo check
```
