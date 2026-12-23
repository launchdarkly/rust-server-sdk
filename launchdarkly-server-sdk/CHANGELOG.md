# Change log

All notable changes to the LaunchDarkly Rust server-side SDK will be documented in this file. This project adheres to [Semantic Versioning](http://semver.org).

## [3.4.2](https://github.com/launchdarkly/rust-server-sdk/compare/3.4.1...3.4.2) (2026-12-23)


### Bug Fixes

* Don't engage the FDv1 fallback when no FDv2 synchronizer is configured ([#232](https://github.com/launchdarkly/rust-server-sdk/issues/232)) ([7aeb874](https://github.com/launchdarkly/rust-server-sdk/commit/7aeb87453230a8fa08a4c87f01d80f0eed6d2693))

## [3.4.1](https://github.com/launchdarkly/rust-server-sdk/compare/3.4.0...3.4.1) (2026-11-19)


### Bug Fixes

* Clear empty FDv2 selectors and omit basis parameters ([#213](https://github.com/launchdarkly/rust-server-sdk/issues/213)) ([366c8cc](https://github.com/launchdarkly/rust-server-sdk/commit/366c8cc500018186ade9ffae96a5d011276b3086))
* Record the default stage in analytics events when a migration flag value is not a string ([#219](https://github.com/launchdarkly/rust-server-sdk/issues/219)) ([16b9434](https://github.com/launchdarkly/rust-server-sdk/commit/16b943479938d87711653f5a1f7228b1ed150d43))
* Record the default value in analytics events when a typed evaluation has the wrong type ([#215](https://github.com/launchdarkly/rust-server-sdk/issues/215)) ([9eeefa2](https://github.com/launchdarkly/rust-server-sdk/commit/9eeefa2c5f0186e843d72a37599d0825877226da))

## [3.4.0](https://github.com/launchdarkly/rust-server-sdk/compare/3.3.2...3.4.0) (2026-11-16)


### Features

* Request and decode gzip-compressed polling responses ([#214](https://github.com/launchdarkly/rust-server-sdk/issues/214)) ([48222ba](https://github.com/launchdarkly/rust-server-sdk/commit/48222babcd8334e394616ae52fff5093b79d7a66))


### Bug Fixes

* Bump MSRV from 1.97 to 1.98 ([#216](https://github.com/launchdarkly/rust-server-sdk/issues/216)) ([942dd63](https://github.com/launchdarkly/rust-server-sdk/commit/942dd633778c10f980e365886b7e5b7b8d81b6f1))
* Honor a goodbye's malformed protocolFallbackTTL as a fallback signal ([#208](https://github.com/launchdarkly/rust-server-sdk/issues/208)) ([40f5832](https://github.com/launchdarkly/rust-server-sdk/commit/40f58325ff9066796c656e26d5d6c6b61d0badfd))

## [3.3.2](https://github.com/launchdarkly/rust-server-sdk/compare/3.3.1...3.3.2) (2026-10-20)


### Bug Fixes

* Bump launchdarkly-server-sdk-evaluation to 2.2.2 ([#209](https://github.com/launchdarkly/rust-server-sdk/issues/209)) ([e949e5e](https://github.com/launchdarkly/rust-server-sdk/commit/e949e5eda777f459921f13cd942d2eceaac08963))
* Ignore FDv2 objects with unrecognized kinds ([#207](https://github.com/launchdarkly/rust-server-sdk/issues/207)) ([3d22f1b](https://github.com/launchdarkly/rust-server-sdk/commit/3d22f1b55f3c0b06a676f5cfef01e8e2ea022d78))

## [3.3.1](https://github.com/launchdarkly/rust-server-sdk/compare/3.3.0...3.3.1) (2026-10-14)


### Bug Fixes

* Bump lru to 0.18.2 for RUSTSEC-2026-0253 ([#206](https://github.com/launchdarkly/rust-server-sdk/issues/206)) ([944aea9](https://github.com/launchdarkly/rust-server-sdk/commit/944aea93a65f7ecf2faa719a45c3ec0aab35c76f))
* Bump MSRV from 1.96 to 1.97 ([#204](https://github.com/launchdarkly/rust-server-sdk/issues/204)) ([487dfd5](https://github.com/launchdarkly/rust-server-sdk/commit/487dfd5a1e73d460a2ad27b01dea0a9135293780))

## [3.3.0](https://github.com/launchdarkly/rust-server-sdk/compare/3.2.0...3.3.0) (2026-09-17)


### Features

* Add FDv2 source traits and result types ([#187](https://github.com/launchdarkly/rust-server-sdk/issues/187)) ([9e84674](https://github.com/launchdarkly/rust-server-sdk/commit/9e846744926c1c2bcb700bbdf8fa6fc30982451b))
* Add FDv2 support to the test data source ([#200](https://github.com/launchdarkly/rust-server-sdk/issues/200)) ([4d8db42](https://github.com/launchdarkly/rust-server-sdk/commit/4d8db4259b4339179b48a405f5b42dc728d58830))
* Add the FDv1 adapter synchronizer ([#192](https://github.com/launchdarkly/rust-server-sdk/issues/192)) ([7bc352f](https://github.com/launchdarkly/rust-server-sdk/commit/7bc352fed2122602ed0cf4dbead4d3c4e3bb9cc1))
* Add the FDv2 data system configuration API ([#193](https://github.com/launchdarkly/rust-server-sdk/issues/193)) ([729538e](https://github.com/launchdarkly/rust-server-sdk/commit/729538eeffe127a241ff02996010195a07954d04))
* Add the FDv2 data system orchestrator ([#190](https://github.com/launchdarkly/rust-server-sdk/issues/190)) ([983c33d](https://github.com/launchdarkly/rust-server-sdk/commit/983c33da32608a52279b795aef0d7044fd16bf83))
* Add the FDv2 polling data source ([#188](https://github.com/launchdarkly/rust-server-sdk/issues/188)) ([fec25e8](https://github.com/launchdarkly/rust-server-sdk/commit/fec25e81584902d1cf5a9f6a92a553f750c83c06))
* Add the FDv2 streaming synchronizer ([#189](https://github.com/launchdarkly/rust-server-sdk/issues/189)) ([e26d224](https://github.com/launchdarkly/rust-server-sdk/commit/e26d22474e5ecb47b302c307aeea5a6eaf72f24c))
* Add the FDv2 transactional store and change-set translation ([#186](https://github.com/launchdarkly/rust-server-sdk/issues/186)) ([e623336](https://github.com/launchdarkly/rust-server-sdk/commit/e623336ce4a3faf0af2d0b0cc5dd9fc85a750bd7))
* Honor the FDv1 fallback directive in the orchestrator ([#191](https://github.com/launchdarkly/rust-server-sdk/issues/191)) ([14bffc3](https://github.com/launchdarkly/rust-server-sdk/commit/14bffc3de77bbe2c2cdeb8ff3b777fbd5be91381))


### Bug Fixes

* Add doctests for the FDv2 config and custom-source APIs ([#199](https://github.com/launchdarkly/rust-server-sdk/issues/199)) ([b4dc72f](https://github.com/launchdarkly/rust-server-sdk/commit/b4dc72f67e4f1edbf974ee369c2de880b134ab89))
* Bump MSRV from 1.95 to 1.96 ([#197](https://github.com/launchdarkly/rust-server-sdk/issues/197)) ([d1c3f17](https://github.com/launchdarkly/rust-server-sdk/commit/d1c3f179df7c5ed508490101fe0aa040da53d6c1))

## [3.2.0](https://github.com/launchdarkly/rust-server-sdk/compare/3.1.2...3.2.0) (2026-08-10)


### Features

* Add FDv2 wire format and protocol handler ([#177](https://github.com/launchdarkly/rust-server-sdk/issues/177)) ([a94f88c](https://github.com/launchdarkly/rust-server-sdk/commit/a94f88c0f40cc0f7af002d7c619611ec8ac7cfcb))
* Add optional float-roundtrip feature ([#184](https://github.com/launchdarkly/rust-server-sdk/issues/184)) ([465b231](https://github.com/launchdarkly/rust-server-sdk/commit/465b2313faf89b72d851fd54a5a8dccf00ca61b5))

## [3.1.2](https://github.com/launchdarkly/rust-server-sdk/compare/3.1.1...3.1.2) (2026-07-21)


### Bug Fixes

* Bump MSRV from 1.94 to 1.95 ([#179](https://github.com/launchdarkly/rust-server-sdk/issues/179)) ([103afe1](https://github.com/launchdarkly/rust-server-sdk/commit/103afe1b8cba69e010b824f5a9e799f8bc020869))
* Redact private attributes in migration op events ([#181](https://github.com/launchdarkly/rust-server-sdk/issues/181)) ([d2e51bc](https://github.com/launchdarkly/rust-server-sdk/commit/d2e51bcabbdbe4c88c4f6a2604936b204e32207d))

## [3.1.1](https://github.com/launchdarkly/rust-server-sdk/compare/3.1.0...3.1.1) (2026-06-08)


### Bug Fixes

* Bump MSRV from 1.93 to 1.94 ([#173](https://github.com/launchdarkly/rust-server-sdk/issues/173)) ([1d2ce03](https://github.com/launchdarkly/rust-server-sdk/commit/1d2ce038a692ed1f07549ac1e752ce9445a1e6b5))

## [3.1.0](https://github.com/launchdarkly/rust-server-sdk/compare/3.0.3...3.1.0) (2026-05-29)


### Features

* add X-LaunchDarkly-Instance-Id header (SDK-2359) ([#170](https://github.com/launchdarkly/rust-server-sdk/issues/170)) ([370cb10](https://github.com/launchdarkly/rust-server-sdk/commit/370cb10f45c343998cfa961c5b8d0897849393f6))

## [3.0.3](https://github.com/launchdarkly/rust-server-sdk/compare/3.0.2...3.0.3) (2026-05-11)


### Bug Fixes

* keep StreamingDataSource alive on non-Eof stream errors ([#168](https://github.com/launchdarkly/rust-server-sdk/issues/168)) ([b91a9ca](https://github.com/launchdarkly/rust-server-sdk/commit/b91a9caaca9941c462e5d854197d9556e6503d39))

## [3.0.2](https://github.com/launchdarkly/rust-server-sdk/compare/3.0.1...3.0.2) (2026-04-20)


### Bug Fixes

* Bump MSRV from 1.92 to 1.93 ([#164](https://github.com/launchdarkly/rust-server-sdk/issues/164)) ([f432bbf](https://github.com/launchdarkly/rust-server-sdk/commit/f432bbfeb1418875b3f537f361a9123deaf7a886))

## [3.0.1](https://github.com/launchdarkly/rust-server-sdk/compare/3.0.0...3.0.1) (2026-03-06)


### Bug Fixes

* Bump MSRV from 1.91 to 1.92 ([#160](https://github.com/launchdarkly/rust-server-sdk/issues/160)) ([a83abad](https://github.com/launchdarkly/rust-server-sdk/commit/a83abad5882b7f8b39e988afcfef09d1184a9750))

## [3.0.0](https://github.com/launchdarkly/rust-server-sdk/compare/2.6.3...3.0.0) (2026-03-04)


### ⚠ BREAKING CHANGES

* Remove deprecated initialized_async function
* Allow filtering all_flags_state to mobile only
* Add native-tls feature
* Enable event compression by default
* Replace local hyper dependency with new launchdarkly-sdk-transport

### Features

* Add native-tls feature ([0ea0703](https://github.com/launchdarkly/rust-server-sdk/commit/0ea0703db22444f97f7e4fd42d74c18a43d4859d))
* Add support for test datasource ([0ea0703](https://github.com/launchdarkly/rust-server-sdk/commit/0ea0703db22444f97f7e4fd42d74c18a43d4859d))
* Allow filtering all_flags_state to mobile only ([0ea0703](https://github.com/launchdarkly/rust-server-sdk/commit/0ea0703db22444f97f7e4fd42d74c18a43d4859d))
* Choose crypto library with crypto-(aws-lc-rs|openssl) features ([0ea0703](https://github.com/launchdarkly/rust-server-sdk/commit/0ea0703db22444f97f7e4fd42d74c18a43d4859d))
* Enable event compression by default ([0ea0703](https://github.com/launchdarkly/rust-server-sdk/commit/0ea0703db22444f97f7e4fd42d74c18a43d4859d))
* Remove deprecated initialized_async function ([0ea0703](https://github.com/launchdarkly/rust-server-sdk/commit/0ea0703db22444f97f7e4fd42d74c18a43d4859d))
* Replace local hyper dependency with new launchdarkly-sdk-transport ([0ea0703](https://github.com/launchdarkly/rust-server-sdk/commit/0ea0703db22444f97f7e4fd42d74c18a43d4859d))
* Support synchronous event sending with new flush_blocking method ([0ea0703](https://github.com/launchdarkly/rust-server-sdk/commit/0ea0703db22444f97f7e4fd42d74c18a43d4859d))

## [2.6.3](https://github.com/launchdarkly/rust-server-sdk/compare/2.6.2...2.6.3) (2026-01-26)


### Bug Fixes

* Bump LRU minimum from 0.13.0 to 0.16.3 ([bff3dff](https://github.com/launchdarkly/rust-server-sdk/commit/bff3dff0fb2da9e2ddf591d502e8208a368a4cc1))
* Bump MSRV from 1.83 to 1.85 ([bff3dff](https://github.com/launchdarkly/rust-server-sdk/commit/bff3dff0fb2da9e2ddf591d502e8208a368a4cc1))
* Bump MSRV from 1.85 to 1.88 ([#145](https://github.com/launchdarkly/rust-server-sdk/issues/145)) ([45552c9](https://github.com/launchdarkly/rust-server-sdk/commit/45552c974f6841fbab895b148e443bbd6e51de65))
* Bump MSRV from 1.88 to 1.91 ([#147](https://github.com/launchdarkly/rust-server-sdk/issues/147)) ([e497ad8](https://github.com/launchdarkly/rust-server-sdk/commit/e497ad85129a747e788cdaa726c3c23389303bc6))

## [2.6.2](https://github.com/launchdarkly/rust-server-sdk/compare/2.6.1...2.6.2) (2025-12-18)


### Bug Fixes

* Bump eventsource client from v0.14.0 -&gt; v0.16.0 ([90ddf72](https://github.com/launchdarkly/rust-server-sdk/commit/90ddf721f70ffc8ec2e88333efc52d9ca6dee5cb))
* Bump MSRV from 1.82 to 1.83 ([90ddf72](https://github.com/launchdarkly/rust-server-sdk/commit/90ddf721f70ffc8ec2e88333efc52d9ca6dee5cb))
* Update aws-lc-rs from v1.13.3 to 1.14.1 ([#128](https://github.com/launchdarkly/rust-server-sdk/issues/128)) ([1295da6](https://github.com/launchdarkly/rust-server-sdk/commit/1295da6492e03eeae9b8d03d1ac40fe996b7a4a7))

## [2.6.1](https://github.com/launchdarkly/rust-server-sdk/compare/2.6.0...2.6.1) (2025-08-27)


### Bug Fixes

* Replace ring usage with aws lc rs for FIPS compliance ([#124](https://github.com/launchdarkly/rust-server-sdk/issues/124)) ([843355e](https://github.com/launchdarkly/rust-server-sdk/commit/843355e591bdb6e70fab81b891854ce647bb0f1e))

## [2.6.0](https://github.com/launchdarkly/rust-server-sdk/compare/2.5.1...2.6.0) (2025-07-08)


### Features

* Inline context for custom and migration op events ([#120](https://github.com/launchdarkly/rust-server-sdk/issues/120)) ([7a5da5c](https://github.com/launchdarkly/rust-server-sdk/commit/7a5da5cc8ed898e16a5be8d75bdceeb72712d5d7))


### Bug Fixes

* Bump MSRV to 1.82.0 ([#121](https://github.com/launchdarkly/rust-server-sdk/issues/121)) ([e55c176](https://github.com/launchdarkly/rust-server-sdk/commit/e55c1764f502368775d6835637a4e56bdef0f2c1))

## [2.5.1](https://github.com/launchdarkly/rust-server-sdk/compare/2.5.0...2.5.1) (2025-03-24)


### Bug Fixes

* Bump eventsource-client 0.13 -&gt; 0.14 ([ae56d7c](https://github.com/launchdarkly/rust-server-sdk/commit/ae56d7c0d0d7d86f58b3fd2c27d93b04901721b8))
* Bump lru 0.12 -&gt; 0.13 ([ae56d7c](https://github.com/launchdarkly/rust-server-sdk/commit/ae56d7c0d0d7d86f58b3fd2c27d93b04901721b8))
* Bump rand 0.8 -&gt; 0.9 ([ae56d7c](https://github.com/launchdarkly/rust-server-sdk/commit/ae56d7c0d0d7d86f58b3fd2c27d93b04901721b8))
* Bump thiserror 1.0 -&gt; 2.0 ([ae56d7c](https://github.com/launchdarkly/rust-server-sdk/commit/ae56d7c0d0d7d86f58b3fd2c27d93b04901721b8))

## [2.5.0](https://github.com/launchdarkly/rust-server-sdk/compare/2.4.1...2.5.0) (2025-03-21)


### Features

* Add support for daemon mode ([#110](https://github.com/launchdarkly/rust-server-sdk/issues/110)) ([1a16e39](https://github.com/launchdarkly/rust-server-sdk/commit/1a16e395a677b0a395279e25bc671e0149526e68))


### Bug Fixes

* Bump MSRV to 1.81 ([#109](https://github.com/launchdarkly/rust-server-sdk/issues/109)) ([1b472ff](https://github.com/launchdarkly/rust-server-sdk/commit/1b472ff0cab78802bd57ba217fd31e7aae11f685))

## [2.4.1](https://github.com/launchdarkly/rust-server-sdk/compare/2.4.0...2.4.1) (2024-12-13)


### Bug Fixes

* Enable event-compression during docs.rs generation ([#104](https://github.com/launchdarkly/rust-server-sdk/issues/104)) ([c50a65d](https://github.com/launchdarkly/rust-server-sdk/commit/c50a65d15551984828b405f18902651ab25f4387))

## [2.4.0](https://github.com/launchdarkly/rust-server-sdk/compare/2.3.0...2.4.0) (2024-12-05)


### Features

* Add option to enable compression of event payloads ([#102](https://github.com/launchdarkly/rust-server-sdk/issues/102)) ([5cc7aac](https://github.com/launchdarkly/rust-server-sdk/commit/5cc7aacc3ce641f94faffa06f24ac5cbeff08ce6))

## [2.3.0](https://github.com/launchdarkly/rust-server-sdk/compare/2.2.1...2.3.0) (2024-10-24)


### Features

* support prerequisite relation data in all_flags_detail ([#99](https://github.com/launchdarkly/rust-server-sdk/issues/99)) ([d0ad003](https://github.com/launchdarkly/rust-server-sdk/commit/d0ad00309b83d0157c729b534a873e230d71a4c8))

## [2.2.1](https://github.com/launchdarkly/rust-server-sdk/compare/2.2.0...2.2.1) (2024-08-08)


### Bug Fixes

* Allow event retries even if initial request fails to connect ([#93](https://github.com/launchdarkly/rust-server-sdk/issues/93)) ([a9c0150](https://github.com/launchdarkly/rust-server-sdk/commit/a9c01501296be0f12ad23c0c8ee9441c5b531d73))
* Suppress error log on `es::Error::Eof` ([#96](https://github.com/launchdarkly/rust-server-sdk/issues/96)) ([20d0891](https://github.com/launchdarkly/rust-server-sdk/commit/20d0891f410dac7b16d52e1be3aa97e47428114c))

## [2.2.0](https://github.com/launchdarkly/rust-server-sdk/compare/2.1.0...2.2.0) (2024-07-19)


### Features

* Add option to omit anonymous users from index and identify events ([#89](https://github.com/launchdarkly/rust-server-sdk/issues/89)) ([78c9668](https://github.com/launchdarkly/rust-server-sdk/commit/78c9668ed7999873b8ff045b61092363adbd6fc2))
* Add support for migrations ([#90](https://github.com/launchdarkly/rust-server-sdk/issues/90)) ([445ab74](https://github.com/launchdarkly/rust-server-sdk/commit/445ab74b9da88b8cf3904c50d74900f448ae02fe))
* Add wait_for_initialization with timeout parameter ([#76](https://github.com/launchdarkly/rust-server-sdk/issues/76)) ([45e3451](https://github.com/launchdarkly/rust-server-sdk/commit/45e3451b80e4f3104795410655e845cf9bfb7962))


### Bug Fixes

* Bump rustc to 1.74 ([#78](https://github.com/launchdarkly/rust-server-sdk/issues/78)) ([0c1c58d](https://github.com/launchdarkly/rust-server-sdk/commit/0c1c58d446b1f8c4cbaaf0813ee1855683cd319f))

## [2.1.0](https://github.com/launchdarkly/rust-server-sdk/compare/2.0.2...2.1.0) (2024-03-15)


### Features

* Inline contexts for all evaluation events ([#63](https://github.com/launchdarkly/rust-server-sdk/issues/63)) ([b31b5e7](https://github.com/launchdarkly/rust-server-sdk/commit/b31b5e77cc2a0edf7fdbed84974c76df7b3a02d4))
* Redact anonymous attributes within feature events ([#64](https://github.com/launchdarkly/rust-server-sdk/issues/64)) ([66e2e54](https://github.com/launchdarkly/rust-server-sdk/commit/66e2e54106cbed5c2f35806eaff0165f5351ccc6))

## [2.0.2](https://github.com/launchdarkly/rust-server-sdk/compare/2.0.1...2.0.2) (2023-12-21)


### Bug Fixes

* Bump MSRV to 1.70.0 ([#61](https://github.com/launchdarkly/rust-server-sdk/issues/61)) ([3a4d8e7](https://github.com/launchdarkly/rust-server-sdk/commit/3a4d8e734d25b0adea7e77d0b43c13f451059b6a))
* **deps:** Bump hyper to fix CVE-2022-31394 ([#59](https://github.com/launchdarkly/rust-server-sdk/issues/59)) ([fdd2c32](https://github.com/launchdarkly/rust-server-sdk/commit/fdd2c3285dacf8caf3a0730f2b760e69707086be))
* **deps:** Bump tokio to fix CVE-2021-45710 ([#60](https://github.com/launchdarkly/rust-server-sdk/issues/60)) ([64d6e7b](https://github.com/launchdarkly/rust-server-sdk/commit/64d6e7b0eef3183ea6de89eaa35708f838c2cbfb))

## [2.0.1](https://github.com/launchdarkly/rust-server-sdk/compare/2.0.0...2.0.1) (2023-11-22)


### Bug Fixes

* Export config::BuildError as ConfigBuildError ([#57](https://github.com/launchdarkly/rust-server-sdk/issues/57)) ([28e8d78](https://github.com/launchdarkly/rust-server-sdk/commit/28e8d78ad485f025a5d12d198fb5a67fd157d815))

## [2.0.0](https://github.com/launchdarkly/rust-server-sdk/compare/1.1.3...2.0.0) (2023-11-17)


### ⚠ BREAKING CHANGES

* Make rustls dependency optional ([#136](https://github.com/launchdarkly/rust-server-sdk/issues/136))
* Update to latest event source client ([#135](https://github.com/launchdarkly/rust-server-sdk/issues/135))

### Features

* Make rustls dependency optional ([#136](https://github.com/launchdarkly/rust-server-sdk/issues/136)) ([fac8df7](https://github.com/launchdarkly/rust-server-sdk/commit/fac8df750ed4ab233edb62fc6d77277ed18e5dba))
* Update to latest event source client ([#135](https://github.com/launchdarkly/rust-server-sdk/issues/135)) ([91f7297](https://github.com/launchdarkly/rust-server-sdk/commit/91f72970908c786c351958311e0ff76ffde715d9))

## [1.1.3] - 2023-08-10
### Fixed:
- Fixed an issue with evaluating user targets as part of a multi-kind context.

## [1.1.2] - 2023-06-26
### Removed:
- Removed reliance on `built` crate.

## [1.1.1] - 2023-05-10
### Fixed:
- The secure mode hashing algorithm has been updated to use the context's fully qualified key.

## [1.1.0] - 2023-05-03
### Changed:
- Updated MSRV from 1.60.0 to 1.64.0

### Fixed:
- Ensure an error is logged if a persistence store fails to initialize appropriately.
- Resolve issue with parsing partially read polling response bodies.

## [1.0.0] - 2022-12-07
The latest version of this SDK supports LaunchDarkly's new custom contexts feature. Contexts are an evolution of a previously-existing concept, "users." Contexts let you create targeting rules for feature flags based on a variety of different information, including attributes pertaining to users, organizations, devices, and more. You can even combine contexts to create "multi-contexts." 

For detailed information about this version, please refer to the list below. For information on how to upgrade from the previous version, please read the [migration guide](https://docs.launchdarkly.com/sdk/server-side/rust/implementation-v1).


### Added:
- Added: `hyper` @ `0.14.17`
- Added: `hyper-rustls` @ `0.23.1`
- Added: types `Context`, `ContextBuilder`, `MultiContextBuilder`, `Reference`, `Kind`

### Changed:
- All SDK methods that accepted users now accept contexts. 
- The [MSRV](https://rust-lang.github.io/rfcs/2495-min-rust-version.html) is now 1.60.0
- Updated: `lru` from `0.7.2` to `0.8.1`
- Updated: `launchdarkly-server-sdk-evaluation` from `1.0.0-beta.5` to `1.0.0`
- Updated: `moka` from `0.7.1` to `0.9.6`
- Updated: `uuid` from `1.0.0-alpha.1` to `1.2.2`

### Fixed:
- Fixed handling of unexpected HTTP status codes.

### Removed:
- Removed `alias` method
- Removed types `User`, `UserBuilder`. See `Context`, `ContextBuilder`, and `MultiContextBuilder` instead.
- Removed `reqwest` dependency
- Removed `threadpool` dependency

## [1.0.0-beta.4] - 2022-11-07
### Added:
- Enforce ApplicationInfo length restrictions.
- Set missing HTTP headers for event payloads.

### Fixed:
- Correct handling of specific temporary network failures.
- Prevent shutdown broadcast error when in polling mode.
- Reset event summaries correctly.

## [1.0.0-beta.3] - 2022-04-06
### Added
- Add support for persistent data stores, which allow flag and segment information to be stored in external databases like redis.
- Introduced `ApplicationInfo`, for configuration of application metadata that may be used in LaunchDarkly analytics or other product features. This does not affect feature flag evaluations.
- Support private attribute configuration for redacting user properties from analytic events.

### Changed
- Pin evaluation crate version to specific beta release.
- Bump versions in multiple dependencies.
- Update to using Rust 2021 edition.
- Update deserialization to handle invalid variation indexes.
- Remove reliance on spectral test crate.
- Allow re-using a connector object between clients to reduce initialization overhead.

### Fixed
- Fixed missing README in published crate.
- Enable HTTPS support for reqwest

## [1.0.0-beta.2] - 2022-02-02
### Added
- Initial support for contract test harness.
- Ensure we can build using musl build tools.

### Changed
- Drop OpenSSL dependency in favor of rustls.

### Fixed
- Creation date is now included in alias events.
- Emit index events for feature events correctly.

## [1.0.0-beta.1] - 2022-01-21
Initial beta release of the LaunchDarkly Server-Side SDK for Rust.
