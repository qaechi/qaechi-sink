# Changelog

## [1.7.0](https://github.com/qaechi/qaechi-sink/compare/qaechi-sink-v1.6.0...qaechi-sink-v1.7.0) (2026-12-20)


### Features

* store provenance.masked per value, adding the column to existing tables ([#29](https://github.com/qaechi/qaechi-sink/issues/29)) ([ce1c62e](https://github.com/qaechi/qaechi-sink/commit/ce1c62eb77b4a4d9f6c4866543957a01851c1354))

## [1.6.0](https://github.com/qaechi/qaechi-sink/compare/qaechi-sink-v1.5.1...qaechi-sink-v1.6.0) (2026-12-08)


### Features

* store provenance.ocr per value and never mark OCR values verified ([#22](https://github.com/qaechi/qaechi-sink/issues/22)) ([d0a4231](https://github.com/qaechi/qaechi-sink/commit/d0a423160d642a469d8e81f34270185bbc96494c))

## [1.5.1](https://github.com/qaechi/qaechi-sink/compare/qaechi-sink-v1.5.0...qaechi-sink-v1.5.1) (2026-12-07)


### Bug Fixes

* **ci:** wait until PyPI serves the release three times in a row before building the image ([#20](https://github.com/qaechi/qaechi-sink/issues/20)) ([01d278f](https://github.com/qaechi/qaechi-sink/commit/01d278f44d15c9c9e2bfa54b58ab1d81da897427))

## [1.5.0](https://github.com/qaechi/qaechi-sink/compare/qaechi-sink-v1.4.0...qaechi-sink-v1.5.0) (2026-12-07)


### Features

* store provenance locator and source URL, adding the columns to … ([#18](https://github.com/qaechi/qaechi-sink/issues/18)) ([d8efe49](https://github.com/qaechi/qaechi-sink/commit/d8efe492a5fc0dcb9e8215feb27f68b99d3dc832))

## [1.4.0](https://github.com/qaechi/qaechi-sink/compare/qaechi-sink-v1.3.0...qaechi-sink-v1.4.0) (2026-12-05)


### Features

* add JSON logs with job IDs and outcomes and a health port ([#16](https://github.com/qaechi/qaechi-sink/issues/16)) ([bf8ebb7](https://github.com/qaechi/qaechi-sink/commit/bf8ebb76fc0a7b4e0020f4644db2d8d457a833f0))

## [1.3.0](https://github.com/qaechi/qaechi-sink/compare/qaechi-sink-v1.2.0...qaechi-sink-v1.3.0) (2026-12-04)


### Features

* add OTel metrics and pgvector evidence vectors ([#11](https://github.com/qaechi/qaechi-sink/issues/11)) ([a9b3b92](https://github.com/qaechi/qaechi-sink/commit/a9b3b927e606dfb5ce2eca0c99ce6d5365219f58))

## [1.2.0](https://github.com/qaechi/qaechi-sink/compare/qaechi-sink-v1.1.0...qaechi-sink-v1.2.0) (2026-12-03)


### Features

* write results as Parquet to S3 or a folder ([#9](https://github.com/qaechi/qaechi-sink/issues/9)) ([62edd3d](https://github.com/qaechi/qaechi-sink/commit/62edd3d2b3f1d37ae3e9d85bd573398e4296c679))

## [1.1.0](https://github.com/qaechi/qaechi-sink/compare/qaechi-sink-v1.0.1...qaechi-sink-v1.1.0) (2026-12-03)


### Features

* batched targets with flush before commit ([#6](https://github.com/qaechi/qaechi-sink/issues/6)) ([1297624](https://github.com/qaechi/qaechi-sink/commit/129762424fd57176d2a24a8a51fe0b14245e254f))

## [1.0.1](https://github.com/qaechi/qaechi-sink/compare/qaechi-sink-v1.0.0...qaechi-sink-v1.0.1) (2026-11-30)


### Documentation

* write the brand name as qaechi ([8ad3712](https://github.com/qaechi/qaechi-sink/commit/8ad3712774fda214c19c7dd3fdae9c39c37a2e2a))
* write the brand name as qaechi ([2b02833](https://github.com/qaechi/qaechi-sink/commit/2b028334c965ae1ab42e9b9955565e112bf240ff))

## [1.0.0](https://github.com/qaechi/qaechi-sink/compare/qaechi-sink-v1.0.0...qaechi-sink-v1.0.0) (2026-11-30)


### Documentation

* write the brand name as qaechi ([8ad3712](https://github.com/qaechi/qaechi-sink/commit/8ad3712774fda214c19c7dd3fdae9c39c37a2e2a))
* write the brand name as qaechi ([2b02833](https://github.com/qaechi/qaechi-sink/commit/2b028334c965ae1ab42e9b9955565e112bf240ff))

## 1.0.0 (2026-11-30)


### Features

* load results into PostgreSQL, MySQL, MongoDB or a webhook ([aa6fbf2](https://github.com/qaechi/qaechi-sink/commit/aa6fbf230bc1c8d8d14e2f52dd8422b482705c49))
