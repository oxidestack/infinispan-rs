# Actualización

<!-- languages:begin -->
[English](../../../guide/upgrading.md) · [Русский](../../ru/guide/upgrading.md) · [中文](../../zh/guide/upgrading.md) · **Español**
<!-- languages:end -->
<!-- translation of docs/guide/upgrading.md: 36fe8a5e1dd0 -->

Cómo pasar un proyecto de la versión de infinispan-rs de la que depende a una más reciente. Busque la sección de cada
versión posterior a la suya y aplíquelas de la más antigua a la más reciente: pasar de 0.1.0 a una versión posterior
significa aplicar la sección de cada versión intermedia y luego la de la versión que quiere. Una versión que no
requiere cambios lo dice. Después, [actualice](#cómo-actualizar) a la versión más reciente en un solo paso: nunca hace
falta instalar antes una versión intermedia.

Cada sección enumera lo que la versión pide a su código: en **Action required**, un cambio que hay que hacer antes de
la actualización o junto con ella; en **Deprecated**, algo que todavía funciona y dejará de hacerlo en una versión
posterior; en **Removed**, algo que ya ha dejado de funcionar. El
[registro de cambios](https://github.com/oxidestack/infinispan-rs/blob/main/CHANGELOG.md) recoge todo lo demás que cambió
cada versión. Solo las versiones tienen sección: una versión candidata (`-rc.N`) se describe en su release de GitHub, y
lo que cambia se escribe aquí bajo la versión que lo incluye.

La documentación de la versión que usa también está en este sitio: el selector de versión de la parte superior de
cada página cambia de una versión a otra, y una página de una versión antigua enlaza la misma página en la más reciente.

## Cómo actualizar

Las versiones siguen el [versionado semántico](https://semver.org/lang/es/spec/v2.0.0.html). Antes de 1.0, una nueva
versión menor (de 0.1 a 0.2) puede cambiar la API; una nueva versión de parche (de 0.1.0 a 0.1.1), no.

1. Lea las secciones siguientes de cada versión posterior a la suya y aplique sus cambios a su código.
2. Cambie la versión en su `Cargo.toml` (`infinispan-rs = "0.2"`) o, para una versión de parche, ejecute
   `cargo update -p infinispan-rs`.
3. Ejecute `cargo build` y sus pruebas. Un cambio de **Action required** que el compilador puede detectar aparece
   aquí; los demás son de comportamiento, y la sección dice cómo comprobarlos.
4. Un clúster se actualiza nodo a nodo. Cada versión habla el protocolo de la versión de Infinispan que porta, de modo que sus nodos, los de la versión anterior y los nodos Java de esa versión de Infinispan forman un mismo clúster. Una versión que porta otra versión de Infinispan lo dice en **Action required**, con lo que eso significa para un clúster mixto.

## Actualizar a 0.2.0 (aún sin publicar)

El port de Infinispan 15.0.19.Final, con ProtoStream 5.0.14.Final. Está en curso en la rama `v15`: el comportamiento
sigue siendo el del port de 14.0.35, y esta sección crece con cada parte que se traslada. Un proyecto que necesite
Infinispan 14.0.35 se queda en `0.1.x`.

### Action required

- Una compilación por ruta necesita la rama `v5.3` de jgroups (la línea `0.2.x`) en `../jgroups-rs`.
- Un clúster de nodos `0.1` no se actualiza a `0.2` nodo a nodo: Infinispan 15 y JGroups 5.3 cambian los formatos en la
  red. Planifique reiniciar el clúster entero y, mientras el port esté en curso, no cuente con que nodos Java 14.0.35 o
  15.0.19 se unan a un nodo de esta rama.
- `ConsistentHash` tiene la variante `Distributed`, y `ConsistentHash::as_replicated` devuelve un `Option`: haga
  `match` sobre el hash o llame a los métodos que `ConsistentHash` ofrece para ambas clases. `ConsistentHashFactoryKind`
  tiene `TopologyAwareSync` y `Default`, y `DefaultConsistentHash::locate_owners_for_segment` devuelve una vista
  `Owners` en lugar de un slice. El compilador señala cada lugar.
- `CacheConfig` tiene los campos `mode`, `num_owners`, `capacity_factor` y `groups`, y `CacheTransport` un método
  obligatorio `send` (una orden sin respuesta). Construya un `CacheConfig` con `CacheConfig::new` y cambie lo que
  necesite, y añada `send` a su propio transporte; el compilador señala cada lugar. `CacheRpcPayload` tiene las
  variantes `BackupWrite` y `Ack`.
- `WriteCommand` tiene la variante `PutMap` (un `putAll`: no tiene una sola `key` ni un solo `segment`),
  `BackupOperation` una variante `PutMap` y `ResponseValue` una variante `Map`. Un `match` sobre ellos necesita la rama
  nueva.

### Deprecated

Nada.

### Removed

Nada.

## Actualizar a 0.1.0 (primera versión, 2026-11-19)

La primera versión de infinispan-rs: las partes de Infinispan 14.0.35.Final que usa una caché `REPL_SYNC` en clúster, interoperables a nivel de protocolo con los nodos Java de esa versión. No hay nada desde lo que actualizar.

### Action required

Nada.

### Deprecated

Nada.

### Removed

Nada.
