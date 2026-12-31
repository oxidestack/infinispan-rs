# infinispan-rs

<!-- languages:begin -->
[English](README.md) · **Русский** · [中文](README.zh-CN.md) · [Español](README.es.md)
<!-- languages:end -->
<!-- translation of README.md: 1d8b89d77e81 -->

Неофициальный порт на Rust тех частей [Infinispan](https://infinispan.org/) 15.0.19.Final, до которых доходит
кластерный кэш `REPL_SYNC`: байтовая оболочка `GlobalMarshaller` и кодек Java Object Serialization, консистентное
хеширование (MurmurHash3, `SyncConsistentHashFactory`), топология кэша и ребалансировка, передача состояния (state
transfer), команды записи и их форма на проводе, слушатели кэша и истечение срока — всё это работает поверх
[jgroups](https://github.com/oxidestack/jgroups).
**Ветка `v15` в работе:** в ней закреплены исходники Infinispan 15.0.19.Final и ProtoStream 5.0.14.Final, а код пока
остаётся портом 14.0.35.Final. Узел, собранный из неё, ещё не взаимодействует с узлами Infinispan 15.0.19; для
Infinispan 14.0.35 используйте [линию `0.1.x`](#линии-версий). Infinispan — товарный знак его владельцев; этот проект не связан с проектом
Infinispan или Red Hat и не одобрен ими, и не содержит переведённого исходного кода Infinispan ([NOTICE](NOTICE)).

Он написан для [mock-server](https://github.com/oxidestack/mock-server) — MockServer на Rust, который должен отвечать в
точности как Java-оригинал, в том числе когда несколько экземпляров делят состояние через Infinispan.

## Линии версий

| Версия крейта | Infinispan | ProtoStream | jgroups | Ветка |
|---|---|---|---|---|
| `0.1.x` | 14.0.35.Final | 4.6.5.Final | `0.1.x` (JGroups 5.2) | `v14`; также `main`, пока не выпущена `0.2.0` |
| `0.2.x` | 15.0.19.Final | 5.0.14.Final | `0.2.x` (JGroups 5.3) | `v15` |

Портированная версия — это свойство кода, а не версия крейта, и у крейта своя SemVer. Infinispan 15 изменил форму
данных на проводе, поэтому два порта — это две линии выпусков: до 1.0 Cargo считает `0.1` и `0.2` несовместимыми, и
требование `infinispan-rs = "0.1"` никогда не подтянет порт 15. `main` остаётся на линии 14.0.35, где ставятся теги
выпусков `0.1.x`, пока порт 15 не будет готов к выпуску; тогда `v15` вливается в `main`, а `0.1.x` продолжается в `v14`.

Каждая линия собирается со своей линией jgroups, склонированной рядом с этим репозиторием как `../jgroups-rs`: `v14` —
с веткой `v5.2` репозитория jgroups, `v15` — с его `v5.3`. Другую Cargo отвергнет, поэтому, чтобы собирать обе линии,
держите два каталога, в каждом свой `jgroups-rs`.

## Установка

Линия `0.1.x` опубликована на crates.io; пакет называется `infinispan-rs`, а в коде — `infinispan`:

```toml
[dependencies]
infinispan-rs = "0.1"
```

`0.2.0` не опубликована. Чтобы попробовать эту ветку, соберите её из исходников, склонировав рядом соседние порты:
[jgroups](https://github.com/oxidestack/jgroups) в ветке `v5.3` и
[caffeine-rs](https://github.com/oxidestack/caffeine-rs) — как `../jgroups-rs` и `../caffeine-rs`. Крейту нужен
Rust 1.88 или новее, он работает на [Tokio](https://tokio.rs).

## Пример

Два узла кластера в памяти (тот же конвейер, каждый запрос и ответ маршалируется, без сети) разделяют
реплицируемый кэш:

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

## Документация

- Руководства на английском, русском, китайском и испанском: <https://oxidestack.github.io/infinispan-rs/>, включая
  [обновление](docs/i18n/ru/guide/upgrading.md) между выпусками.
- Документация API: на docs.rs, когда крейт будет опубликован; до тех пор — `cargo doc --open`. На странице крейта
  сказано, какой класс Infinispan портирует каждый модуль.
- Что изменилось в каждом выпуске: [CHANGELOG.md](CHANGELOG.md).

## Сборка и тесты

```sh
git submodule update --init   # the pinned upstream sources (upstream/, upstream-protostream/), read by some tests
cargo test                    # unit tests, tests over vectors recorded from the real Infinispan
make lint                     # clippy, warnings are errors
make deny                     # licences, advisories and sources (cargo install cargo-deny --locked)
make public-check             # the publication gate
make site                     # the documentation site
```

Векторы в `tests/vectors/` закоммичены; для их пересоздания нужны JDK 17 и Maven (см.
[tests/vectors/README.md](tests/vectors/README.md)), для запуска тестов — нет. Как внести вклад, описано в
[CONTRIBUTING.md](CONTRIBUTING.md); коммиты подписываются (DCO).

## Помощь

Вопрос о том, как работает крейт, можно сначала задать [DeepWiki](https://deepwiki.com/oxidestack/infinispan-rs): он
отвечает по коду и документации этого репозитория, а где он расходится с документацией, права документация. Вопросы,
которые он не решил, — в [Discussions](https://github.com/oxidestack/infinispan-rs/discussions), ошибки — в
[issues](https://github.com/oxidestack/infinispan-rs/issues).

## Лицензия

Код: Apache-2.0 ([LICENSE](LICENSE)). Документация: CC-BY-4.0 ([LICENSE-docs](LICENSE-docs)). Что портирует крейт,
указано в [NOTICE](NOTICE).
