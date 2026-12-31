# infinispan-rs

<!-- languages:begin -->
[English](README.md) · [Русский](README.ru.md) · [中文](README.zh-CN.md) · **Español**
<!-- languages:end -->
<!-- translation of README.md: 1d8b89d77e81 -->

Un port no oficial a Rust de las partes de [Infinispan](https://infinispan.org/) 15.0.19.Final que usa una caché
`REPL_SYNC` en clúster: el envoltorio de bytes de `GlobalMarshaller` y el códec de Java Object Serialization, el hashing
consistente (MurmurHash3, `SyncConsistentHashFactory`), la topología de la caché y el reequilibrado, la transferencia de
estado (state transfer), los comandos de escritura y su forma en la red, los listeners de la caché y la expiración, todo
ello sobre [jgroups](https://github.com/oxidestack/jgroups).
**La rama `v15` está en curso:** fija las fuentes de Infinispan 15.0.19.Final y ProtoStream 5.0.14.Final, y su código
sigue siendo el port de 14.0.35.Final. Un nodo construido con ella todavía no interopera con nodos Infinispan 15.0.19;
para Infinispan 14.0.35, use la [línea `0.1.x`](#líneas-de-versiones). Infinispan es una marca de sus propietarios; este proyecto no está afiliado al
proyecto Infinispan ni a Red Hat ni cuenta con su respaldo, y no contiene código fuente de Infinispan traducido
([NOTICE](NOTICE)).

Se escribió para [mock-server](https://github.com/oxidestack/mock-server), un MockServer en Rust que debe responder
exactamente como el original en Java, también cuando varias instancias comparten estado a través de Infinispan.

## Líneas de versiones

| Versión del crate | Infinispan | ProtoStream | jgroups | Rama |
|---|---|---|---|---|
| `0.1.x` | 14.0.35.Final | 4.6.5.Final | `0.1.x` (JGroups 5.2) | `v14`; también `main` hasta que se publique `0.2.0` |
| `0.2.x` | 15.0.19.Final | 5.0.14.Final | `0.2.x` (JGroups 5.3) | `v15` |

La versión portada es un hecho sobre el código, no la versión del crate, y el crate tiene su propio SemVer.
Infinispan 15 cambió el formato en la red, así que los dos ports son dos líneas de versiones: antes de 1.0, Cargo
considera incompatibles `0.1` y `0.2`, y un requisito `infinispan-rs = "0.1"` nunca toma el port de 15. `main` se queda
en la línea 14.0.35, donde se etiquetan las versiones `0.1.x`, hasta que el port de 15 esté listo para publicarse;
entonces `v15` se fusiona en `main` y `0.1.x` continúa en `v14`.

Cada línea se compila contra su propia línea de jgroups, clonada junto a este repositorio como `../jgroups-rs`: `v14`
contra la rama `v5.2` de jgroups y `v15` contra su `v5.3`. Cargo rechaza la otra, así que para compilar las dos líneas
use dos directorios, cada uno con su propio `jgroups-rs`.

## Instalación

La línea `0.1.x` está en crates.io; el paquete es `infinispan-rs` y el código lo nombra `infinispan`:

```toml
[dependencies]
infinispan-rs = "0.1"
```

`0.2.0` no está publicada. Para probar esta rama, compílela desde el código fuente con los ports vecinos
[jgroups](https://github.com/oxidestack/jgroups), en su rama `v5.3`, y
[caffeine-rs](https://github.com/oxidestack/caffeine-rs) clonados junto a ella como `../jgroups-rs` y
`../caffeine-rs`. El crate necesita Rust 1.88 o posterior y funciona sobre [Tokio](https://tokio.rs).

## Ejemplo

Dos nodos de un clúster en memoria (la misma canalización, cada petición y respuesta serializadas, sin red) comparten
una caché replicada:

```rust
use infinispan::cache::testing::ReplCluster;
use infinispan::commands::object::CacheObject;

#[tokio::main(flavor = "multi_thread")]
async fn main() {
    let cluster = ReplCluster::start(2, &["demo"]).await;
    let key = CacheObject::string("greeting");
    let value = CacheObject::string("hello");

    cluster.cache(0, "demo").put(&key, &value).await.unwrap();
    assert_eq!(cluster.cache(1, "demo").get(&key).await.unwrap(), Some(value));
}
```

## Documentación

- Las guías, en inglés, ruso, chino y español: <https://oxidestack.github.io/infinispan-rs/>, con la
  [actualización](docs/i18n/es/guide/upgrading.md) entre versiones.
- La documentación de la API: en docs.rs cuando el crate se publique; hasta entonces, `cargo doc --open`. La página del
  crate dice qué clase de Infinispan porta cada módulo.
- Qué cambió en cada versión: [CHANGELOG.md](CHANGELOG.md).

## Compilar y probar

```sh
git submodule update --init   # the pinned upstream sources (upstream/, upstream-protostream/), read by some tests
cargo test                    # unit tests, tests over vectors recorded from the real Infinispan
make lint                     # clippy, warnings are errors
make deny                     # licences, advisories and sources (cargo install cargo-deny --locked)
make public-check             # the publication gate
make site                     # the documentation site
```

Los vectores de `tests/vectors/` están en el repositorio; regenerarlos requiere JDK 17 y Maven (véase
[tests/vectors/README.md](tests/vectors/README.md)), ejecutar las pruebas no. [CONTRIBUTING.md](CONTRIBUTING.md)
explica cómo contribuir; los commits llevan sign-off (DCO).

## Ayuda

Una pregunta sobre cómo funciona el crate puede ir primero a [DeepWiki](https://deepwiki.com/oxidestack/infinispan-rs):
responde a partir del código y la documentación de este repositorio, y donde no coincide con la documentación, la
documentación tiene razón. Las preguntas que no resuelva van a
[Discussions](https://github.com/oxidestack/infinispan-rs/discussions), y los errores a
[issues](https://github.com/oxidestack/infinispan-rs/issues).

## Licencia

Código: Apache-2.0 ([LICENSE](LICENSE)). Documentación: CC-BY-4.0 ([LICENSE-docs](LICENSE-docs)). Lo que porta el
crate figura en [NOTICE](NOTICE).
