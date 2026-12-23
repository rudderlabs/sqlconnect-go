# Changelog

## [1.39.0](https://github.com/rudderlabs/sqlconnect-go/compare/v1.38.4...v1.39.0) (2026-12-23)


### Features

* dial control for databricks and fabric connections ([#635](https://github.com/rudderlabs/sqlconnect-go/issues/635)) ([8f887c5](https://github.com/rudderlabs/sqlconnect-go/commit/8f887c5c8bf33c71962eb19ec70b65fe4a72dbb1))


### Bug Fixes

* **redshift:** list columns with SHOW COLUMNS, scoped to one table ([#623](https://github.com/rudderlabs/sqlconnect-go/issues/623)) ([946eed7](https://github.com/rudderlabs/sqlconnect-go/commit/946eed743bb8be530261206634de01a84d6c068a))


### Miscellaneous

* list only live columns after a column is dropped ([#637](https://github.com/rudderlabs/sqlconnect-go/issues/637)) ([c418c12](https://github.com/rudderlabs/sqlconnect-go/commit/c418c12ace52538acaa2093559c49567af17c96c))
* scope workflow permissions and add job timeouts ([#636](https://github.com/rudderlabs/sqlconnect-go/issues/636)) ([ce44e9c](https://github.com/rudderlabs/sqlconnect-go/commit/ce44e9c366ea9c223268cc028ffee3ec18a530de))

## [1.38.4](https://github.com/rudderlabs/sqlconnect-go/compare/v1.38.3...v1.38.4) (2026-12-15)


### Bug Fixes

* **deps:** clear open Go advisories and bump goqu to v10.3.2 (SEC-1323) ([#625](https://github.com/rudderlabs/sqlconnect-go/issues/625)) ([3162f6b](https://github.com/rudderlabs/sqlconnect-go/commit/3162f6bdeb52e02ce4ff9fd967b8228010030088))


### Miscellaneous

* **ci:** remove pr-description-enforcer workflow ([#624](https://github.com/rudderlabs/sqlconnect-go/issues/624)) ([dbb1ef1](https://github.com/rudderlabs/sqlconnect-go/commit/dbb1ef1c94ca8e05456f86b12baba7a496c8f212))
* **sshtunnel:** migrate sql-tunnels to rudder-go-kit v0.91.0 ([#626](https://github.com/rudderlabs/sqlconnect-go/issues/626)) ([d5a654e](https://github.com/rudderlabs/sqlconnect-go/commit/d5a654e38edc658822d59608870b6bf9ed4fc705))

## [1.38.2](https://github.com/rudderlabs/sqlconnect-go/compare/v1.38.1...v1.38.2) (2026-11-27)


### Bug Fixes

* **snowflake:** validate account, region, host and protocol before building the DSN ([#614](https://github.com/rudderlabs/sqlconnect-go/issues/614)) ([64e1459](https://github.com/rudderlabs/sqlconnect-go/commit/64e1459420fc9a0447ff4513b3726b611b635b59))

## [1.38.1](https://github.com/rudderlabs/sqlconnect-go/compare/v1.38.0...v1.38.1) (2026-11-24)


### Bug Fixes

* **clickhouse:** use the upstream clickhouse-go driver ([#615](https://github.com/rudderlabs/sqlconnect-go/issues/615)) ([5939b32](https://github.com/rudderlabs/sqlconnect-go/commit/5939b3229cc2f6dea6031c9881fd81a5eca3f34b))

## [1.38.0](https://github.com/rudderlabs/sqlconnect-go/compare/v1.37.1...v1.38.0) (2026-11-20)


### Features

* **maxcompute:** add a MaxCompute driver for the reverse-ETL source ([#613](https://github.com/rudderlabs/sqlconnect-go/issues/613)) ([6191524](https://github.com/rudderlabs/sqlconnect-go/commit/6191524f1287da1eb630ebd333523f32c7e788b5))


### Miscellaneous

* bump andybalholm/brotli to v1.2.7 ([#601](https://github.com/rudderlabs/sqlconnect-go/issues/601)) ([3908168](https://github.com/rudderlabs/sqlconnect-go/commit/39081685ba98c426815f89fa2e951a2ee53d24de))

## [1.37.1](https://github.com/rudderlabs/sqlconnect-go/compare/v1.37.0...v1.37.1) (2026-11-04)


### Bug Fixes

* **snowflake:** prevent driver mutation of shared HTTP transport ([#610](https://github.com/rudderlabs/sqlconnect-go/issues/610)) ([88ace8b](https://github.com/rudderlabs/sqlconnect-go/commit/88ace8b139ee92aaa582d02312f2b49df12ae891))


### Miscellaneous

* **ci:** move the PR title check to check-pr-title v2.0.3 ([#608](https://github.com/rudderlabs/sqlconnect-go/issues/608)) ([214e4be](https://github.com/rudderlabs/sqlconnect-go/commit/214e4be056c68fa1b651ace7ce355be38d8046ab))
* **clickhouse:** pin validation for table-level and prefix SELECT ([#596](https://github.com/rudderlabs/sqlconnect-go/issues/596)) ([ad2afbb](https://github.com/rudderlabs/sqlconnect-go/commit/ad2afbb490f3d2b8c4dec7def7fb29bbdcd2eae0))

## [1.37.0](https://github.com/rudderlabs/sqlconnect-go/compare/v1.36.0...v1.37.0) (2026-10-31)


### Features

* **sqlerr:** report a missing table, schema or database for every driver ([#604](https://github.com/rudderlabs/sqlconnect-go/issues/604)) ([90c93a8](https://github.com/rudderlabs/sqlconnect-go/commit/90c93a83069936f7b92eb40047450de174b1ad13))

## [1.36.0](https://github.com/rudderlabs/sqlconnect-go/compare/v1.35.1...v1.36.0) (2026-10-28)


### Features

* **snowflake:** migrate driver to v2 and expose error details ([#602](https://github.com/rudderlabs/sqlconnect-go/issues/602)) ([dd3699a](https://github.com/rudderlabs/sqlconnect-go/commit/dd3699af6750a8d9fd213271527ad56af53650ae))

## [1.35.1](https://github.com/rudderlabs/sqlconnect-go/compare/v1.35.0...v1.35.1) (2026-10-28)


### Bug Fixes

* **databricks:** exclude describe metadata from columns ([#603](https://github.com/rudderlabs/sqlconnect-go/issues/603)) ([1ad6327](https://github.com/rudderlabs/sqlconnect-go/commit/1ad63271393a14cd11c7a235f53917a1f4dfe388))

## [1.35.0](https://github.com/rudderlabs/sqlconnect-go/compare/v1.34.0...v1.35.0) (2026-10-20)


### Features

* **clickhouse:** check and stop own queries without system tables ([#594](https://github.com/rudderlabs/sqlconnect-go/issues/594)) ([03261ac](https://github.com/rudderlabs/sqlconnect-go/commit/03261ac56ac6d839789b03ca873d2eeadfdadb19))

## [1.34.0](https://github.com/rudderlabs/sqlconnect-go/compare/v1.33.0...v1.34.0) (2026-10-13)


### Features

* enforce the egress guard in all connectors ([#586](https://github.com/rudderlabs/sqlconnect-go/issues/586)) ([478315a](https://github.com/rudderlabs/sqlconnect-go/commit/478315aae0df83129919538f9bd2321f030149d3))
* **util:** dial-time egress guard and package-level CIDR policy ([#585](https://github.com/rudderlabs/sqlconnect-go/issues/585)) ([e62924b](https://github.com/rudderlabs/sqlconnect-go/commit/e62924b705cb7409b14095db5309c658e5328d54))


### Bug Fixes

* **bigquery:** restrict service account token_uri and universe_domain to Google hosts ([#573](https://github.com/rudderlabs/sqlconnect-go/issues/573)) ([e43cb4f](https://github.com/rudderlabs/sqlconnect-go/commit/e43cb4f6ec775732dd5125897a95602899e80799))


### Miscellaneous

* **clickhouse:** use go-kit v0.82.0 ClickHouse TLS options in chtest ([#584](https://github.com/rudderlabs/sqlconnect-go/issues/584)) ([6cb17b4](https://github.com/rudderlabs/sqlconnect-go/commit/6cb17b4d6fbb97fadd9e71b86ec1707ffdb98115))
* **deps:** bump rudder-go-kit to v0.83.0 ([#591](https://github.com/rudderlabs/sqlconnect-go/issues/591)) ([cfae6e7](https://github.com/rudderlabs/sqlconnect-go/commit/cfae6e7abf930d8f1ed6ca622ec25e081e652eb2))

## [1.33.0](https://github.com/rudderlabs/sqlconnect-go/compare/v1.32.0...v1.33.0) (2026-10-07)


### Features

* **fabric:** add Microsoft Fabric SQL driver ([#581](https://github.com/rudderlabs/sqlconnect-go/issues/581)) ([9ca7452](https://github.com/rudderlabs/sqlconnect-go/commit/9ca74525898693dfa5a63b056d818e240cfb63c0))

## [1.32.0](https://github.com/rudderlabs/sqlconnect-go/compare/v1.31.0...v1.32.0) (2026-10-06)


### Features

* **clickhouse:** add a ClickHouse driver for the reverse-ETL source ([#574](https://github.com/rudderlabs/sqlconnect-go/issues/574)) ([03999b9](https://github.com/rudderlabs/sqlconnect-go/commit/03999b9adfed989b5b0fb4b7e811f8b5a17ec9b2))

## [1.31.0](https://github.com/rudderlabs/sqlconnect-go/compare/v1.30.3...v1.31.0) (2026-09-28)


### Features

* **bigquery:** allow caller-supplied client options ([#569](https://github.com/rudderlabs/sqlconnect-go/issues/569)) ([46670cb](https://github.com/rudderlabs/sqlconnect-go/commit/46670cb0331d2e618fa0b021e74fe8fea87247e0))

## [1.30.3](https://github.com/rudderlabs/sqlconnect-go/compare/v1.30.2...v1.30.3) (2026-09-02)


### Bug Fixes

* a NaN or Inf cell must not fail an entire JSON query ([#560](https://github.com/rudderlabs/sqlconnect-go/issues/560)) ([a85e111](https://github.com/rudderlabs/sqlconnect-go/commit/a85e111def32e0491fa012068518c1e8fb3f0060))

## [1.30.2](https://github.com/rudderlabs/sqlconnect-go/compare/v1.30.1...v1.30.2) (2026-08-12)


### Bug Fixes

* **util:** allow private addresses so PrivateLink warehouses keep working ([#549](https://github.com/rudderlabs/sqlconnect-go/issues/549)) ([c371abb](https://github.com/rudderlabs/sqlconnect-go/commit/c371abb74668c45b0b267c138085387accb3b354))

## [1.30.1](https://github.com/rudderlabs/sqlconnect-go/compare/v1.30.0...v1.30.1) (2026-08-12)


### Bug Fixes

* **databricks,trino:** allow loopback for local test databases ([#546](https://github.com/rudderlabs/sqlconnect-go/issues/546)) ([9c64e95](https://github.com/rudderlabs/sqlconnect-go/commit/9c64e956522f6503fd23d394fd3db3cf8714e319))
* validate the ssh tunnel host ([#548](https://github.com/rudderlabs/sqlconnect-go/issues/548)) ([e75387b](https://github.com/rudderlabs/sqlconnect-go/commit/e75387b4ac49e7f2648155907eb01386a1d7724f))

## [1.30.0](https://github.com/rudderlabs/sqlconnect-go/compare/v1.28.1...v1.30.0) (2026-08-10)


### Bug Fixes

* **bigquery:** reject google credential documents that are not service accounts ([#542](https://github.com/rudderlabs/sqlconnect-go/issues/542)) ([5b56b90](https://github.com/rudderlabs/sqlconnect-go/commit/5b56b9055e1733d3371cfc595ee0b084ef653464))
* validate connection hosts consistently across connectors ([#541](https://github.com/rudderlabs/sqlconnect-go/issues/541)) ([0162037](https://github.com/rudderlabs/sqlconnect-go/commit/0162037c0308d5d2a2dc2719fd1bdb681dd04ba8))


### Miscellaneous

* force release 1.30.0 ([#544](https://github.com/rudderlabs/sqlconnect-go/issues/544)) ([6b8346d](https://github.com/rudderlabs/sqlconnect-go/commit/6b8346defed1a3bc5cb61ea5ddc818267a480ac4))
* force release 1.30.0 ([#545](https://github.com/rudderlabs/sqlconnect-go/issues/545)) ([633f5d3](https://github.com/rudderlabs/sqlconnect-go/commit/633f5d3b5a16cb41442be022f0572676123c9bbf))

## [1.28.1](https://github.com/rudderlabs/sqlconnect-go/compare/v1.28.0...v1.28.1) (2026-08-04)


### Bug Fixes

* **mysql:** build the dsn from typed fields instead of string formatting ([#531](https://github.com/rudderlabs/sqlconnect-go/issues/531)) ([228da7f](https://github.com/rudderlabs/sqlconnect-go/commit/228da7f3c34912e1aa1c744111ae41aece31c7d1))

## [1.28.0](https://github.com/rudderlabs/sqlconnect-go/compare/v1.27.0...v1.28.0) (2026-07-09)


### Features

* **json:** narrow json typing to native semi-structured types ([#522](https://github.com/rudderlabs/sqlconnect-go/issues/522)) ([f79b15d](https://github.com/rudderlabs/sqlconnect-go/commit/f79b15d8fc76255ee730bc882e8499769c207619))

## [1.27.0](https://github.com/rudderlabs/sqlconnect-go/compare/v1.26.0...v1.27.0) (2026-06-29)


### Features

* **array:** map array&lt;string&gt; warehouse columns + serialize as JSON arrays ([#517](https://github.com/rudderlabs/sqlconnect-go/issues/517)) ([6f4e406](https://github.com/rudderlabs/sqlconnect-go/commit/6f4e406d9d82943532542c58504a892cda40e35e))


### Miscellaneous

* **databricks:** expect null for all-null STRUCT in column-mapping testdata ([#518](https://github.com/rudderlabs/sqlconnect-go/issues/518)) ([a19d910](https://github.com/rudderlabs/sqlconnect-go/commit/a19d910b2ab382240267cae638abc6246db4137d))
* update codeowners ([#515](https://github.com/rudderlabs/sqlconnect-go/issues/515)) ([158b389](https://github.com/rudderlabs/sqlconnect-go/commit/158b3897ee501ae8e189840ad8759d7be0aba260))

## [1.26.0](https://github.com/rudderlabs/sqlconnect-go/compare/v1.25.2...v1.26.0) (2026-06-10)


### Features

* **databricks:** bump github.com/databricks/databricks-sql-go from 1.10.0 to 1.12.0 ([#502](https://github.com/rudderlabs/sqlconnect-go/issues/502)) ([d68b3a6](https://github.com/rudderlabs/sqlconnect-go/commit/d68b3a6afeb0d24515f940e7eafd9d8c7f39bda6))
* **deps:** bump github.com/aws/aws-sdk-go-v2/service/sts from 1.41.10 to 1.42.3 ([#490](https://github.com/rudderlabs/sqlconnect-go/issues/490)) ([4c2c400](https://github.com/rudderlabs/sqlconnect-go/commit/4c2c4009303ebf68c5361107adf46f18feac8ee3))
* **redshiftdata:** bump github.com/aws/aws-sdk-go-v2/service/redshiftdata from 1.38.4 to 1.40.1 ([#500](https://github.com/rudderlabs/sqlconnect-go/issues/500)) ([be2c9e8](https://github.com/rudderlabs/sqlconnect-go/commit/be2c9e8cbe88aa9df89cab79ba799708a6a2f1c1))


### Bug Fixes

* **bigquery:** migrate credential options to WithAuthCredentials* (ServiceAccount) ([#492](https://github.com/rudderlabs/sqlconnect-go/issues/492)) ([500d383](https://github.com/rudderlabs/sqlconnect-go/commit/500d383b16dad7015fc3ece360cac380e00a2a43))


### Miscellaneous

* add dependabot cooldown ([#468](https://github.com/rudderlabs/sqlconnect-go/issues/468)) ([2b09c56](https://github.com/rudderlabs/sqlconnect-go/commit/2b09c562082a56aecda5c1faf43da2244686b199))
* **deps:** bump actions/create-github-app-token from 3.0.0 to 3.2.0 ([#493](https://github.com/rudderlabs/sqlconnect-go/issues/493)) ([841bf95](https://github.com/rudderlabs/sqlconnect-go/commit/841bf950291483819a074f8dc6a8224a935dc8ff))
* **deps:** bump actions/labeler from 6.0.1 to 6.1.0 ([#496](https://github.com/rudderlabs/sqlconnect-go/issues/496)) ([069b5a6](https://github.com/rudderlabs/sqlconnect-go/commit/069b5a67b437e3891ad0d9322ad55405d71ca799))
* **deps:** bump codecov/codecov-action from 5.5.2 to 7.0.0 ([#494](https://github.com/rudderlabs/sqlconnect-go/issues/494)) ([5b522cb](https://github.com/rudderlabs/sqlconnect-go/commit/5b522cba4197a48acc8e34408cfc2faaf7a323c2))
* **deps:** bump golang.org/x/crypto from 0.51.0 to 0.52.0 ([#501](https://github.com/rudderlabs/sqlconnect-go/issues/501)) ([6ba33b0](https://github.com/rudderlabs/sqlconnect-go/commit/6ba33b03e7f0a80ae7643358b489ccbe2294aaf3))
* **deps:** bump golangci/golangci-lint-action from 8.0.0 to 9.2.1 ([#498](https://github.com/rudderlabs/sqlconnect-go/issues/498)) ([2cbb7f5](https://github.com/rudderlabs/sqlconnect-go/commit/2cbb7f56dc6dc58be22163de2d174c62da863576))
* **deps:** bump google.golang.org/api from 0.267.0 to 0.280.0 ([#503](https://github.com/rudderlabs/sqlconnect-go/issues/503)) ([9ffaf40](https://github.com/rudderlabs/sqlconnect-go/commit/9ffaf4073b0e4ebb226632ad536a4acf9cea8322))
* **deps:** bump step-security/harden-runner from 2.16.0 to 2.19.4 ([#499](https://github.com/rudderlabs/sqlconnect-go/issues/499)) ([3babb21](https://github.com/rudderlabs/sqlconnect-go/commit/3babb21f9ce11dceb6622bf1a998a2880c0b48ec))
* **docs:** bootstrap agent knowledge for sqlconnect-go ([#497](https://github.com/rudderlabs/sqlconnect-go/issues/497)) ([fcd11d4](https://github.com/rudderlabs/sqlconnect-go/commit/fcd11d43006d983640e101b48ffcaa936f1a8dd7))
* exclude trino from cleanup ([#478](https://github.com/rudderlabs/sqlconnect-go/issues/478)) ([4feb215](https://github.com/rudderlabs/sqlconnect-go/commit/4feb215980f7ae082c78b69d6b1c48058f0ef769))
* **vuln:** scope workflow permissions to least privilege (SEC-167) ([#479](https://github.com/rudderlabs/sqlconnect-go/issues/479)) ([c57b20b](https://github.com/rudderlabs/sqlconnect-go/commit/c57b20b0f77c753ecc2b3b1f1acd5b1609f029b5))

## [1.25.2](https://github.com/rudderlabs/sqlconnect-go/compare/v1.25.1...v1.25.2) (2026-04-03)


### Bug Fixes

* **redshift:** handle timetz values without timezone offset from Data API ([#466](https://github.com/rudderlabs/sqlconnect-go/issues/466)) ([8680bb8](https://github.com/rudderlabs/sqlconnect-go/commit/8680bb82f40ab5f20ef8202a29adf469eaeb971a))
* remove catalog validation from ListColumns method for databricks ([#464](https://github.com/rudderlabs/sqlconnect-go/issues/464)) ([38b5161](https://github.com/rudderlabs/sqlconnect-go/commit/38b5161b12893ce2f9c4298532e5ba4a33ca14dd))


### Miscellaneous

* **deps:** bump actions/create-github-app-token from 2.2.1 to 3.0.0 ([#458](https://github.com/rudderlabs/sqlconnect-go/issues/458)) ([595a2f8](https://github.com/rudderlabs/sqlconnect-go/commit/595a2f8db5a4cf7bcfb80a293d1a2090fdad1cc9))
* **deps:** bump actions/download-artifact from 5.0.0 to 8.0.1 ([#457](https://github.com/rudderlabs/sqlconnect-go/issues/457)) ([897e669](https://github.com/rudderlabs/sqlconnect-go/commit/897e669232ecf459065958f046bbe334e55e203b))
* **deps:** bump actions/setup-go from 6.2.0 to 6.3.0 ([#452](https://github.com/rudderlabs/sqlconnect-go/issues/452)) ([e0fe47f](https://github.com/rudderlabs/sqlconnect-go/commit/e0fe47fa50befbe938b56033df0e7d6a3a4d3f0e))
* **deps:** bump actions/upload-artifact from 4.6.2 to 7.0.0 ([#448](https://github.com/rudderlabs/sqlconnect-go/issues/448)) ([8c39d00](https://github.com/rudderlabs/sqlconnect-go/commit/8c39d0052ce6a1fb602f59b960ed02fe7f39e7a5))
* **deps:** bump cloud.google.com/go/bigquery from 1.73.1 to 1.74.0 ([#451](https://github.com/rudderlabs/sqlconnect-go/issues/451)) ([8eb0b1b](https://github.com/rudderlabs/sqlconnect-go/commit/8eb0b1bbc081086bdf2d74407fc728e6bcf112ce))
* **deps:** bump github.com/aws/aws-sdk-go-v2/config from 1.32.7 to 1.32.12 ([#460](https://github.com/rudderlabs/sqlconnect-go/issues/460)) ([efb0425](https://github.com/rudderlabs/sqlconnect-go/commit/efb0425815b507930a80fab796a1f6bc1033cea6))
* **deps:** bump github.com/databricks/databricks-sql-go from 1.9.0 to 1.10.0 ([#443](https://github.com/rudderlabs/sqlconnect-go/issues/443)) ([e25c0c9](https://github.com/rudderlabs/sqlconnect-go/commit/e25c0c92500541ced36bc91e8e42209cfd3b241b))
* **deps:** bump golang.org/x/crypto from 0.48.0 to 0.49.0 ([#459](https://github.com/rudderlabs/sqlconnect-go/issues/459)) ([e782b9c](https://github.com/rudderlabs/sqlconnect-go/commit/e782b9cc6898b8ca94d20ae50510143f894e84e2))
* **deps:** bump step-security/harden-runner from 2.14.2 to 2.16.0 ([#456](https://github.com/rudderlabs/sqlconnect-go/issues/456)) ([7a6d6bf](https://github.com/rudderlabs/sqlconnect-go/commit/7a6d6bfe5c4b1eb87b9b7a9280eb397450ca8b25))
* **deps:** bump the go_modules group across 1 directory with 4 updates ([#467](https://github.com/rudderlabs/sqlconnect-go/issues/467)) ([8797b7c](https://github.com/rudderlabs/sqlconnect-go/commit/8797b7cabdf58fc4e866c2131f5d0c9425f8af1a))

## [1.25.1](https://github.com/rudderlabs/sqlconnect-go/compare/v1.25.0...v1.25.1) (2026-03-24)


### Bug Fixes

* add catalog aware table existence for snowflake ([#462](https://github.com/rudderlabs/sqlconnect-go/issues/462)) ([af47448](https://github.com/rudderlabs/sqlconnect-go/commit/af47448ce3a59b999f19c3b8857f897e665ce472))

## [1.25.0](https://github.com/rudderlabs/sqlconnect-go/compare/v1.24.1...v1.25.0) (2026-03-12)


### Features

* catalog aware schema and table listing ([#447](https://github.com/rudderlabs/sqlconnect-go/issues/447)) ([cf9192f](https://github.com/rudderlabs/sqlconnect-go/commit/cf9192f52b03882bf80289b0b8288587ad3e8eaa))


### Miscellaneous

* **deps:** bump actions/stale from 9.1.0 to 10.2.0 ([#442](https://github.com/rudderlabs/sqlconnect-go/issues/442)) ([b0b45f8](https://github.com/rudderlabs/sqlconnect-go/commit/b0b45f81778e7a5bb597997099826d3f91dd43eb))
* **deps:** bump github.com/rudderlabs/rudder-go-kit from 0.72.0 to 0.72.3 ([#436](https://github.com/rudderlabs/sqlconnect-go/issues/436)) ([0bbd4c8](https://github.com/rudderlabs/sqlconnect-go/commit/0bbd4c8093f19a84524d9ba6dc39d5ed27c35993))
* **deps:** bump google.golang.org/api from 0.265.0 to 0.266.0 ([#437](https://github.com/rudderlabs/sqlconnect-go/issues/437)) ([0730a20](https://github.com/rudderlabs/sqlconnect-go/commit/0730a20e4c568ee6c3d9ce00315facefc3b39793))
* replace goimports with gci ([#446](https://github.com/rudderlabs/sqlconnect-go/issues/446)) ([1dfb5a7](https://github.com/rudderlabs/sqlconnect-go/commit/1dfb5a76ddfff79a8d4f652f5a2879d83b912ea5))

## [1.24.1](https://github.com/rudderlabs/sqlconnect-go/compare/v1.24.0...v1.24.1) (2026-02-14)


### Miscellaneous

* upgrade to go 1.26 and include go fix in fmt makefile target ([#434](https://github.com/rudderlabs/sqlconnect-go/issues/434)) ([1d3066d](https://github.com/rudderlabs/sqlconnect-go/commit/1d3066dc25f53414da6cbaef68b40b5303d892e7))

## [1.24.0](https://github.com/rudderlabs/sqlconnect-go/compare/v1.23.0...v1.24.0) (2026-02-12)


### Features

* add ListCatalogs method to CatalogAdmin interface ([#427](https://github.com/rudderlabs/sqlconnect-go/issues/427)) ([2899478](https://github.com/rudderlabs/sqlconnect-go/commit/28994780685d570e992d5b890c1107424e346aba))
* **databricks:** bump github.com/databricks/databricks-sql-go from 1.8.0 to 1.9.0 ([#431](https://github.com/rudderlabs/sqlconnect-go/issues/431)) ([e6df6b6](https://github.com/rudderlabs/sqlconnect-go/commit/e6df6b6a0a3eb82371d809a1a7fa9af1ec60ea5e))


### Miscellaneous

* **deps:** bump cloud.google.com/go/bigquery from 1.72.0 to 1.73.1 ([#429](https://github.com/rudderlabs/sqlconnect-go/issues/429)) ([9c1603f](https://github.com/rudderlabs/sqlconnect-go/commit/9c1603f219beaaa750aab9386606e4d7e24e3516))
* **deps:** bump github.com/rudderlabs/rudder-go-kit from 0.71.0 to 0.71.1 ([#432](https://github.com/rudderlabs/sqlconnect-go/issues/432)) ([82b3c0d](https://github.com/rudderlabs/sqlconnect-go/commit/82b3c0d58f17afa36a1fccc11d4725ff6e8ef2bd))
* **deps:** bump step-security/harden-runner from 2.14.1 to 2.14.2 ([#428](https://github.com/rudderlabs/sqlconnect-go/issues/428)) ([a3487e3](https://github.com/rudderlabs/sqlconnect-go/commit/a3487e34d30024db8999f7be9a74e36a4911c739))

## [1.23.0](https://github.com/rudderlabs/sqlconnect-go/compare/v1.22.0...v1.23.0) (2026-02-04)


### Features

* dialect can be used independently without needing db connection ([#420](https://github.com/rudderlabs/sqlconnect-go/issues/420)) ([63ffdb1](https://github.com/rudderlabs/sqlconnect-go/commit/63ffdb1a3dd46dd4c7df7efb6a16279d18cb289d))
* **snowflake:** bump github.com/snowflakedb/gosnowflake from 1.14.0 to 1.18.1 ([#425](https://github.com/rudderlabs/sqlconnect-go/issues/425)) ([ae20534](https://github.com/rudderlabs/sqlconnect-go/commit/ae2053451e5fa425c78b5f6b769bec51839b114f))


### Miscellaneous

* **deps:** bump actions/create-github-app-token from 2.1.4 to 2.2.1 ([#421](https://github.com/rudderlabs/sqlconnect-go/issues/421)) ([cd3b5c8](https://github.com/rudderlabs/sqlconnect-go/commit/cd3b5c853d5d49cb9b099dc628dc50cbb9a3d844))
* **deps:** bump github.com/lib/pq from 1.10.9 to 1.11.1 ([#422](https://github.com/rudderlabs/sqlconnect-go/issues/422)) ([64cea18](https://github.com/rudderlabs/sqlconnect-go/commit/64cea18b6fafca53773e39f02b51f74698dd0e96))
* **deps:** bump github.com/samber/lo from 1.51.0 to 1.52.0 ([#423](https://github.com/rudderlabs/sqlconnect-go/issues/423)) ([62c7a34](https://github.com/rudderlabs/sqlconnect-go/commit/62c7a34f5f0ca2f75e9c7a3e9ad4221731c7fccc))
* **deps:** bump github.com/sirupsen/logrus from 1.9.3 to 1.9.4 ([#426](https://github.com/rudderlabs/sqlconnect-go/issues/426)) ([cdf44d6](https://github.com/rudderlabs/sqlconnect-go/commit/cdf44d66b1d3591aa1431d2b6c28031b7da084db))
* **deps:** bump google.golang.org/api from 0.263.0 to 0.264.0 ([#424](https://github.com/rudderlabs/sqlconnect-go/issues/424)) ([f5301e8](https://github.com/rudderlabs/sqlconnect-go/commit/f5301e86eb3f7a419496c0c6e6d0139d46c4a5c8))
* **SEC-58:** migrate release-please from PAT to GitHub App token ([#418](https://github.com/rudderlabs/sqlconnect-go/issues/418)) ([c7c1612](https://github.com/rudderlabs/sqlconnect-go/commit/c7c16129b1f968119f8529cea546518036715b20))

## [1.22.0](https://github.com/rudderlabs/sqlconnect-go/compare/v1.21.0...v1.22.0) (2026-01-28)


### Features

* **bigquery:** bump cloud.google.com/go/bigquery from 1.69.0 to 1.72.0 ([#413](https://github.com/rudderlabs/sqlconnect-go/issues/413)) ([4e94499](https://github.com/rudderlabs/sqlconnect-go/commit/4e94499e67c7540a87c0e2a97601c411b14bce87))
* **redshift:** bump github.com/aws/aws-sdk-go-v2/service/redshiftdata from 1.33.1 to 1.38.4 ([#416](https://github.com/rudderlabs/sqlconnect-go/issues/416)) ([fa18efd](https://github.com/rudderlabs/sqlconnect-go/commit/fa18efd899b1858a67d4b06c77430221ce1469c0))


### Miscellaneous

* apply security best practices from step security ([#376](https://github.com/rudderlabs/sqlconnect-go/issues/376)) ([ad99ae2](https://github.com/rudderlabs/sqlconnect-go/commit/ad99ae2dd0f63ecfb16797197f542bffd31f38be))
* apply security best practices from step security ([#383](https://github.com/rudderlabs/sqlconnect-go/issues/383)) ([9d44cc8](https://github.com/rudderlabs/sqlconnect-go/commit/9d44cc813ad34753a9f24bcf8c49c4a42ca77e05))
* **deps:** bump actions/checkout from 5.0.0 to 6.0.2 ([#407](https://github.com/rudderlabs/sqlconnect-go/issues/407)) ([8fb80b4](https://github.com/rudderlabs/sqlconnect-go/commit/8fb80b4a480300a5452b087113bff47f000366f9))
* **deps:** bump actions/labeler from 5.0.0 to 6.0.1 ([#409](https://github.com/rudderlabs/sqlconnect-go/issues/409)) ([4ac165e](https://github.com/rudderlabs/sqlconnect-go/commit/4ac165ee53166727fa6b657aa0aa881882c023ae))
* **deps:** bump actions/setup-go from 5.5.0 to 6.2.0 ([#411](https://github.com/rudderlabs/sqlconnect-go/issues/411)) ([ae3fb7f](https://github.com/rudderlabs/sqlconnect-go/commit/ae3fb7fdd72337d7cd4f4a3627f0d9097fcad001))
* **deps:** bump cloud.google.com/go from 0.121.4 to 0.123.0 ([#414](https://github.com/rudderlabs/sqlconnect-go/issues/414)) ([defb76e](https://github.com/rudderlabs/sqlconnect-go/commit/defb76eb95c051bbce0015ee9f7354bdf3598e13))
* **deps:** bump codecov/codecov-action from 5.5.1 to 5.5.2 ([#408](https://github.com/rudderlabs/sqlconnect-go/issues/408)) ([82c54b6](https://github.com/rudderlabs/sqlconnect-go/commit/82c54b62bd52bb7916718dc6c07405795712b471))
* **deps:** bump github.com/aws/aws-sdk-go-v2/config from 1.30.1 to 1.32.7 ([#415](https://github.com/rudderlabs/sqlconnect-go/issues/415)) ([90bc897](https://github.com/rudderlabs/sqlconnect-go/commit/90bc89736c6b9e3d90e35757d56b432f577fd4db))
* **deps:** bump rudder-go-kit from 0.61.1 to 0.71.0 ([#406](https://github.com/rudderlabs/sqlconnect-go/issues/406)) ([1208fc2](https://github.com/rudderlabs/sqlconnect-go/commit/1208fc2635f1be098750d5ead8f4f096a9c75c51))
* **deps:** bump step-security/harden-runner from 2.13.2 to 2.14.1 ([#410](https://github.com/rudderlabs/sqlconnect-go/issues/410)) ([670d7c8](https://github.com/rudderlabs/sqlconnect-go/commit/670d7c897dd53642135fe981b9da12cc42e2592d))

## [1.21.0](https://github.com/rudderlabs/sqlconnect-go/compare/v1.20.3...v1.21.0) (2025-09-02)


### Features

* **databricks:** bump github.com/databricks/databricks-sql-go from 1.6.1 to 1.8.0 ([#351](https://github.com/rudderlabs/sqlconnect-go/issues/351)) ([1aefe8d](https://github.com/rudderlabs/sqlconnect-go/commit/1aefe8dcec4a553135a1ea82d777cef53ef58fec))
* **mysql:** bump github.com/go-sql-driver/mysql from 1.8.1 to 1.9.3 ([#342](https://github.com/rudderlabs/sqlconnect-go/issues/342)) ([b5b93d7](https://github.com/rudderlabs/sqlconnect-go/commit/b5b93d7adca7894c51ddb8a4f19255ae4353290b))


### Miscellaneous

* bump rudder-go-kit to v0.61.1 ([#361](https://github.com/rudderlabs/sqlconnect-go/issues/361)) ([0b393e4](https://github.com/rudderlabs/sqlconnect-go/commit/0b393e4ff6f790a63cce324385f4ca9fe9628a85))
* **deps:** bump actions/checkout from 4 to 5 ([#359](https://github.com/rudderlabs/sqlconnect-go/issues/359)) ([e4e123b](https://github.com/rudderlabs/sqlconnect-go/commit/e4e123b43ebc4720ac6b3f0eff81092b9f3381dd))
* **deps:** bump actions/download-artifact from 4 to 5 ([#356](https://github.com/rudderlabs/sqlconnect-go/issues/356)) ([66ecc5c](https://github.com/rudderlabs/sqlconnect-go/commit/66ecc5c0db650332b7edd4e3df2411ce2ce961ee))
* **deps:** bump amannn/action-semantic-pull-request from 5 to 6 ([#358](https://github.com/rudderlabs/sqlconnect-go/issues/358)) ([2fe67fd](https://github.com/rudderlabs/sqlconnect-go/commit/2fe67fdf3bbc49fd6b726d8ffb60c6048ef2ecdc))
* **deps:** bump github.com/go-viper/mapstructure/v2 from 2.2.1 to 2.3.0 in the go_modules group ([#344](https://github.com/rudderlabs/sqlconnect-go/issues/344)) ([ccd8b86](https://github.com/rudderlabs/sqlconnect-go/commit/ccd8b860f413ba238e5b9925d87df1ad47e207b1))
* **deps:** bump golangci/golangci-lint-action from 7 to 8 ([#328](https://github.com/rudderlabs/sqlconnect-go/issues/328)) ([a557646](https://github.com/rudderlabs/sqlconnect-go/commit/a557646ec92b39d66607dd438121f60b26191b1d))
* **deps:** bump google.golang.org/api from 0.231.0 to 0.248.0 ([#360](https://github.com/rudderlabs/sqlconnect-go/issues/360)) ([54a88fc](https://github.com/rudderlabs/sqlconnect-go/commit/54a88fcaf3a73b3b28d3512c79afdeac0952b2d1))

## [1.20.3](https://github.com/rudderlabs/sqlconnect-go/compare/v1.20.2...v1.20.3) (2025-05-07)


### Miscellaneous

* **deps:** bump cloud.google.com/go from 0.120.0 to 0.121.0 ([#326](https://github.com/rudderlabs/sqlconnect-go/issues/326)) ([8d0f45b](https://github.com/rudderlabs/sqlconnect-go/commit/8d0f45b2f8f328165bb06b92b5c9d5159b31f7d7))
* **deps:** bump github.com/samber/lo from 1.49.1 to 1.50.0 ([#327](https://github.com/rudderlabs/sqlconnect-go/issues/327)) ([8a5f218](https://github.com/rudderlabs/sqlconnect-go/commit/8a5f218ff9b376fcf3230d0e3e9dc47ed4057406))
* **deps:** bump github.com/snowflakedb/gosnowflake from 1.13.3 to 1.14.0 ([#325](https://github.com/rudderlabs/sqlconnect-go/issues/325)) ([cad7ae0](https://github.com/rudderlabs/sqlconnect-go/commit/cad7ae08bd2b08b031fe6a29ef5dd41a972c1f22))
* **deps:** bump google.golang.org/api from 0.229.0 to 0.231.0 ([#324](https://github.com/rudderlabs/sqlconnect-go/issues/324)) ([8cb65e0](https://github.com/rudderlabs/sqlconnect-go/commit/8cb65e0d83f8234e507be755eedbd8b015b9bd7b))

## [1.20.2](https://github.com/rudderlabs/sqlconnect-go/compare/v1.20.1...v1.20.2) (2025-05-05)


### Miscellaneous

* **deps:** bump cloud.google.com/go/bigquery from 1.66.2 to 1.67.0 ([#312](https://github.com/rudderlabs/sqlconnect-go/issues/312)) ([cc0311b](https://github.com/rudderlabs/sqlconnect-go/commit/cc0311bed771b9817ff42886a3164f702f7c9866))
* **deps:** bump github.com/rudderlabs/rudder-go-kit from 0.46.2 to 0.49.0 ([#321](https://github.com/rudderlabs/sqlconnect-go/issues/321)) ([7b792c5](https://github.com/rudderlabs/sqlconnect-go/commit/7b792c58ba236f77fd406caa119371e7256e2ac9))
* **deps:** bump github.com/snowflakedb/gosnowflake from 1.13.1 to 1.13.2 ([#319](https://github.com/rudderlabs/sqlconnect-go/issues/319)) ([9a32a38](https://github.com/rudderlabs/sqlconnect-go/commit/9a32a387ae10247c8b348004dd85c4f50a852b43))
* **deps:** bump github.com/snowflakedb/gosnowflake from 1.13.1 to 1.13.3 in the go_modules group ([#322](https://github.com/rudderlabs/sqlconnect-go/issues/322)) ([a7fc353](https://github.com/rudderlabs/sqlconnect-go/commit/a7fc35387244b9faf9a21607c3cff7bbbc63c9e9))
* **deps:** bump golangci/golangci-lint-action from 6 to 7 ([#307](https://github.com/rudderlabs/sqlconnect-go/issues/307)) ([5ffd8bb](https://github.com/rudderlabs/sqlconnect-go/commit/5ffd8bb10eec9640088f9b67a7aff6960ddd504e))

## [1.20.1](https://github.com/rudderlabs/sqlconnect-go/compare/v1.20.0...v1.20.1) (2025-04-30)


### Miscellaneous

* **deps:** bump github.com/aws/aws-sdk-go-v2/config from 1.29.7 to 1.29.14 ([#320](https://github.com/rudderlabs/sqlconnect-go/issues/320)) ([5dbd481](https://github.com/rudderlabs/sqlconnect-go/commit/5dbd48132ff3f8653c17f25aa9d149e062052bf3))
* **deps:** bump github.com/ory/dockertest/v3 from 3.11.0 to 3.12.0 ([#314](https://github.com/rudderlabs/sqlconnect-go/issues/314)) ([cfe2a62](https://github.com/rudderlabs/sqlconnect-go/commit/cfe2a62e7cbb55caf1ea096947c5fecb1a955151))
* **deps:** bump golang.org/x/crypto from 0.36.0 to 0.37.0 ([#313](https://github.com/rudderlabs/sqlconnect-go/issues/313)) ([6b6527d](https://github.com/rudderlabs/sqlconnect-go/commit/6b6527dfd7e855257a9c14b216fcb4e53082bf61))
* **deps:** bump the go_modules group with 2 updates ([#317](https://github.com/rudderlabs/sqlconnect-go/issues/317)) ([062e9f6](https://github.com/rudderlabs/sqlconnect-go/commit/062e9f645ed2785794427e0ed56930a846430c65))

## [1.20.0](https://github.com/rudderlabs/sqlconnect-go/compare/v1.19.0...v1.20.0) (2025-04-09)


### Features

* **bigquery:** bump cloud.google.com/go/bigquery from 1.66.0 to 1.66.2 ([#281](https://github.com/rudderlabs/sqlconnect-go/issues/281)) ([7dd7b0c](https://github.com/rudderlabs/sqlconnect-go/commit/7dd7b0c0653a37ec3b20d8f2927a7931b968579d))
* **redshift:** bump github.com/aws/aws-sdk-go-v2/service/redshiftdata from 1.31.12 to 1.33.1 ([#308](https://github.com/rudderlabs/sqlconnect-go/issues/308)) ([86f7d3b](https://github.com/rudderlabs/sqlconnect-go/commit/86f7d3bcf794067a35989ff4e69b3790b361311a))
* **snowflake:** bump github.com/snowflakedb/gosnowflake from 1.12.1 to 1.13.1 ([#293](https://github.com/rudderlabs/sqlconnect-go/issues/293)) ([f1f64ac](https://github.com/rudderlabs/sqlconnect-go/commit/f1f64acda6f40565396bdfe6de6af05a4674e24d))
* **trino:** bump github.com/trinodb/trino-go-client from 0.321.0 to 0.323.0 ([#309](https://github.com/rudderlabs/sqlconnect-go/issues/309)) ([b4839e5](https://github.com/rudderlabs/sqlconnect-go/commit/b4839e5ae8dd0ba3f4a88adf0d2193dddd0a5ffd))


### Miscellaneous

* bump go version to 1.24 ([#301](https://github.com/rudderlabs/sqlconnect-go/issues/301)) ([7c1fb0a](https://github.com/rudderlabs/sqlconnect-go/commit/7c1fb0ae9852eb47670dcb7bb7ee0b9d1412773a))
* **deps:** bump beatlabs/delete-old-branches-action from 0.0.10 to 0.0.11 ([#297](https://github.com/rudderlabs/sqlconnect-go/issues/297)) ([09c64d1](https://github.com/rudderlabs/sqlconnect-go/commit/09c64d1354bc778bcc02579f6c647a03f45f73c0))
* **deps:** bump cloud.google.com/go from 0.118.1 to 0.120.0 ([#303](https://github.com/rudderlabs/sqlconnect-go/issues/303)) ([5ad0650](https://github.com/rudderlabs/sqlconnect-go/commit/5ad065029230bdf6ef6d1670957c26f18eb6ed78))
* **deps:** bump github.com/aws/aws-sdk-go-v2 from 1.36.2 to 1.36.3 ([#292](https://github.com/rudderlabs/sqlconnect-go/issues/292)) ([8a89143](https://github.com/rudderlabs/sqlconnect-go/commit/8a89143a4560d31ed0cf050470dea0a125ec1c62))
* **deps:** bump github.com/aws/aws-sdk-go-v2/service/sts from 1.33.15 to 1.33.18 ([#310](https://github.com/rudderlabs/sqlconnect-go/issues/310)) ([18fd372](https://github.com/rudderlabs/sqlconnect-go/commit/18fd372646dc28cc49e481063eb6d24bf866f794))
* **deps:** bump github.com/dlclark/regexp2 from 1.11.4 to 1.11.5 ([#284](https://github.com/rudderlabs/sqlconnect-go/issues/284)) ([71dd661](https://github.com/rudderlabs/sqlconnect-go/commit/71dd661fb50c978abbdf179351d52228651eeb00))
* **deps:** bump github.com/go-jose/go-jose/v3 from 3.0.3 to 3.0.4 in the go_modules group ([#290](https://github.com/rudderlabs/sqlconnect-go/issues/290)) ([154ffcd](https://github.com/rudderlabs/sqlconnect-go/commit/154ffcd0e92d2aba219f2da80ee652e005426a77))
* **deps:** bump golang.org/x/crypto from 0.33.0 to 0.36.0 ([#302](https://github.com/rudderlabs/sqlconnect-go/issues/302)) ([77af90e](https://github.com/rudderlabs/sqlconnect-go/commit/77af90e76c85e2b24d51388ae0be980b3b841f50))

## [1.19.0](https://github.com/rudderlabs/sqlconnect-go/compare/v1.18.1...v1.19.0) (2025-03-28)


### Features

* support for MFA cache on Snowflake ([#298](https://github.com/rudderlabs/sqlconnect-go/issues/298)) ([d045fd2](https://github.com/rudderlabs/sqlconnect-go/commit/d045fd2a97c6d22543f914e0008c297f6184836e))

## [1.18.1](https://github.com/rudderlabs/sqlconnect-go/compare/v1.18.0...v1.18.1) (2025-03-21)


### Miscellaneous

* **databricks:** avoid using information schema for list columns ([#295](https://github.com/rudderlabs/sqlconnect-go/issues/295)) ([b814742](https://github.com/rudderlabs/sqlconnect-go/commit/b81474227c54ad2bc0160012a386f63751ad0ad3))

## [1.18.0](https://github.com/rudderlabs/sqlconnect-go/compare/v1.17.0...v1.18.0) (2025-02-25)


### Features

* support for databricks oauth ([#286](https://github.com/rudderlabs/sqlconnect-go/issues/286)) ([4df34db](https://github.com/rudderlabs/sqlconnect-go/commit/4df34dbca63ccfb7bc00b5af3e8957272033ef2b))


### Miscellaneous

* **deps:** bump github.com/aws/aws-sdk-go-v2/config from 1.29.4 to 1.29.7 ([#287](https://github.com/rudderlabs/sqlconnect-go/issues/287)) ([5c3cbb3](https://github.com/rudderlabs/sqlconnect-go/commit/5c3cbb38746a652149b19129add1ec96c639a17d))

## [1.17.0](https://github.com/rudderlabs/sqlconnect-go/compare/v1.16.0...v1.17.0) (2025-02-13)


### Features

* **redshift:** bump github.com/aws/aws-sdk-go-v2/service/redshiftdata from 1.31.6 to 1.31.12 ([#276](https://github.com/rudderlabs/sqlconnect-go/issues/276)) ([cc8db6f](https://github.com/rudderlabs/sqlconnect-go/commit/cc8db6ffcccbae1d7cd79b067694105cdd09b343))


### Miscellaneous

* **deps:** bump github.com/aws/aws-sdk-go-v2/service/sts from 1.33.12 to 1.33.14 ([#277](https://github.com/rudderlabs/sqlconnect-go/issues/277)) ([ecb6b91](https://github.com/rudderlabs/sqlconnect-go/commit/ecb6b9119495b2d7149b61c4702eee99fb97a428))
* **deps:** bump github.com/rudderlabs/rudder-go-kit from 0.46.1 to 0.46.2 ([#274](https://github.com/rudderlabs/sqlconnect-go/issues/274)) ([fe2b6a8](https://github.com/rudderlabs/sqlconnect-go/commit/fe2b6a860f6173189cd87087002076ff4fea3b68))
* **deps:** bump google.golang.org/api from 0.219.0 to 0.221.0 ([#279](https://github.com/rudderlabs/sqlconnect-go/issues/279)) ([d1f6ea2](https://github.com/rudderlabs/sqlconnect-go/commit/d1f6ea227f39aec8089eaf3c7cd850b46d4435d1))
* rerun test fails ([#280](https://github.com/rudderlabs/sqlconnect-go/issues/280)) ([c9ee171](https://github.com/rudderlabs/sqlconnect-go/commit/c9ee17161b0429cde53b01352c6817cc02e12bd8))

## [1.16.0](https://github.com/rudderlabs/sqlconnect-go/compare/v1.15.0...v1.16.0) (2025-02-03)


### Features

* **trino:** bump github.com/trinodb/trino-go-client from 0.320.0 to 0.321.0 ([#261](https://github.com/rudderlabs/sqlconnect-go/issues/261)) ([33f40c6](https://github.com/rudderlabs/sqlconnect-go/commit/33f40c62d89d16ecb125b45c59aa46dedd77cdf5))


### Miscellaneous

* **deps:** bump cloud.google.com/go from 0.118.0 to 0.118.1 ([#271](https://github.com/rudderlabs/sqlconnect-go/issues/271)) ([4fa7010](https://github.com/rudderlabs/sqlconnect-go/commit/4fa7010439667889f0ab2d9c910d3f8b423794bb))
* **deps:** bump github.com/aws/aws-sdk-go-v2/config from 1.28.7 to 1.29.1 ([#258](https://github.com/rudderlabs/sqlconnect-go/issues/258)) ([8f89697](https://github.com/rudderlabs/sqlconnect-go/commit/8f89697f61ee0d6f5837b3a6e34ef8889e430721))
* **deps:** bump github.com/aws/aws-sdk-go-v2/config from 1.29.1 to 1.29.2 ([#264](https://github.com/rudderlabs/sqlconnect-go/issues/264)) ([7fcc5fd](https://github.com/rudderlabs/sqlconnect-go/commit/7fcc5fdfbe3ae3e1dd3971692d9ea47ae1db641a))
* **deps:** bump github.com/aws/aws-sdk-go-v2/config from 1.29.2 to 1.29.4 ([#272](https://github.com/rudderlabs/sqlconnect-go/issues/272)) ([1510fe9](https://github.com/rudderlabs/sqlconnect-go/commit/1510fe931129d0d2bcf92dd516d156c2d0617a05))
* **deps:** bump github.com/rudderlabs/rudder-go-kit from 0.45.0 to 0.46.1 ([#257](https://github.com/rudderlabs/sqlconnect-go/issues/257)) ([2dc911e](https://github.com/rudderlabs/sqlconnect-go/commit/2dc911e0711c26bf6d71b8994448f23af15f19fc))
* **deps:** bump github.com/samber/lo from 1.47.0 to 1.49.0 ([#266](https://github.com/rudderlabs/sqlconnect-go/issues/266)) ([bb8afef](https://github.com/rudderlabs/sqlconnect-go/commit/bb8afef95474a6f0d3b25d9ba15a31c8624a7b7b))
* **deps:** bump github.com/samber/lo from 1.49.0 to 1.49.1 ([#270](https://github.com/rudderlabs/sqlconnect-go/issues/270)) ([4603fcd](https://github.com/rudderlabs/sqlconnect-go/commit/4603fcd532dfe48e87501973e4b65c6bda3bd0e6))
* **deps:** bump google.golang.org/api from 0.216.0 to 0.218.0 ([#263](https://github.com/rudderlabs/sqlconnect-go/issues/263)) ([e746a89](https://github.com/rudderlabs/sqlconnect-go/commit/e746a89750aabe3dbd38dafa70aa726285da1472))
* **deps:** bump google.golang.org/api from 0.218.0 to 0.219.0 ([#269](https://github.com/rudderlabs/sqlconnect-go/issues/269)) ([57f5692](https://github.com/rudderlabs/sqlconnect-go/commit/57f56927e9ff65d09c259e20bf757babfe27ea19))

## [1.15.0](https://github.com/rudderlabs/sqlconnect-go/compare/v1.14.0...v1.15.0) (2025-01-15)


### Features

* **redshift:** bump github.com/aws/aws-sdk-go-v2/service/redshiftdata from 1.30.1 to 1.31.6 ([#256](https://github.com/rudderlabs/sqlconnect-go/issues/256)) ([651a562](https://github.com/rudderlabs/sqlconnect-go/commit/651a562589496555bf09d0fd82c3e854d5eb9c30))
* **snowflake:** support oauth authentication ([#236](https://github.com/rudderlabs/sqlconnect-go/issues/236)) ([9bc7188](https://github.com/rudderlabs/sqlconnect-go/commit/9bc71882c3ff3506a6be31a6889beadaeab9b527))


### Miscellaneous

* **deps:** bump cloud.google.com/go from 0.116.0 to 0.118.0 ([#254](https://github.com/rudderlabs/sqlconnect-go/issues/254)) ([f1c7235](https://github.com/rudderlabs/sqlconnect-go/commit/f1c72357a16e7eb7c86be29f280e362890512ea3))
* **deps:** bump github.com/aws/aws-sdk-go-v2 from 1.32.7 to 1.32.8 ([#252](https://github.com/rudderlabs/sqlconnect-go/issues/252)) ([c9a6308](https://github.com/rudderlabs/sqlconnect-go/commit/c9a6308111e5016575c73e2ce2a873ef89fc27c5))
* **deps:** bump github.com/aws/aws-sdk-go-v2/config from 1.28.1 to 1.28.7 ([#249](https://github.com/rudderlabs/sqlconnect-go/issues/249)) ([e0a5f5e](https://github.com/rudderlabs/sqlconnect-go/commit/e0a5f5ebb927b02b58f6e887248f43bba3eedcef))
* **deps:** bump github.com/gliderlabs/ssh from 0.3.7 to 0.3.8 ([#243](https://github.com/rudderlabs/sqlconnect-go/issues/243)) ([78799cb](https://github.com/rudderlabs/sqlconnect-go/commit/78799cb9b6a531cb8ff570d5a8c510b5484ec9df))
* **deps:** bump github.com/stretchr/testify from 1.9.0 to 1.10.0 ([#244](https://github.com/rudderlabs/sqlconnect-go/issues/244)) ([11a4261](https://github.com/rudderlabs/sqlconnect-go/commit/11a42616681459a97031800ad19a51d45286eb74))
* **deps:** bump golang.org/x/crypto from 0.31.0 to 0.32.0 ([#253](https://github.com/rudderlabs/sqlconnect-go/issues/253)) ([e7ddbd9](https://github.com/rudderlabs/sqlconnect-go/commit/e7ddbd90423e8c401d4b5fff17ac5c60e0070e87))
* **deps:** bump golang.org/x/net from 0.31.0 to 0.33.0 in the go_modules group ([#251](https://github.com/rudderlabs/sqlconnect-go/issues/251)) ([7132109](https://github.com/rudderlabs/sqlconnect-go/commit/7132109c3d14ae29eda1ddd6c3bfa7f5eecb2dda))
* **deps:** bump google.golang.org/api from 0.210.0 to 0.216.0 ([#255](https://github.com/rudderlabs/sqlconnect-go/issues/255)) ([76d0416](https://github.com/rudderlabs/sqlconnect-go/commit/76d041615137f3d5580aa4fb7cdd374c988d7779))

## [1.14.0](https://github.com/rudderlabs/sqlconnect-go/compare/v1.13.0...v1.14.0) (2024-12-13)


### Features

* **bigquery:** bump cloud.google.com/go/bigquery from 1.63.1 to 1.65.0 ([#238](https://github.com/rudderlabs/sqlconnect-go/issues/238)) ([a582787](https://github.com/rudderlabs/sqlconnect-go/commit/a582787d115717db6dd74cb9e2451f32bd6019c0))
* **databricks:** normalize column names ([#241](https://github.com/rudderlabs/sqlconnect-go/issues/241)) ([8161d20](https://github.com/rudderlabs/sqlconnect-go/commit/8161d2062f304d1ef3b37821dd5eea830816c8cf))
* **snowflake:** bump github.com/snowflakedb/gosnowflake from 1.11.1 to 1.12.1 ([#237](https://github.com/rudderlabs/sqlconnect-go/issues/237)) ([8dbffab](https://github.com/rudderlabs/sqlconnect-go/commit/8dbffab429a99a131fb0bacd3ea7d04d6c78b958))
* **trino:** bump github.com/trinodb/trino-go-client from 0.317.0 to 0.320.0 ([#231](https://github.com/rudderlabs/sqlconnect-go/issues/231)) ([79c9333](https://github.com/rudderlabs/sqlconnect-go/commit/79c93331eb49d1d79c75e88a0487f7740660cf88))


### Miscellaneous

* **deps:** bump codecov/codecov-action from 4 to 5 ([#234](https://github.com/rudderlabs/sqlconnect-go/issues/234)) ([5eb7be9](https://github.com/rudderlabs/sqlconnect-go/commit/5eb7be9623095fd7c373fab407a23f9b565feeb6))
* **deps:** bump github.com/rudderlabs/rudder-go-kit from 0.43.0 to 0.45.0 ([#235](https://github.com/rudderlabs/sqlconnect-go/issues/235)) ([e1b526f](https://github.com/rudderlabs/sqlconnect-go/commit/e1b526f98d4e5aa76f47e1baa028501b8f2ff4f6))
* **deps:** bump github.com/tidwall/gjson from 1.17.3 to 1.18.0 ([#229](https://github.com/rudderlabs/sqlconnect-go/issues/229)) ([bbcffdb](https://github.com/rudderlabs/sqlconnect-go/commit/bbcffdbe1a3c9650c60ca02221bf071d80622d32))
* **deps:** bump golang.org/x/crypto from 0.29.0 to 0.31.0 in the go_modules group ([#240](https://github.com/rudderlabs/sqlconnect-go/issues/240)) ([5757306](https://github.com/rudderlabs/sqlconnect-go/commit/5757306ea8bf4d93d5ed2743ba37730f4b03a923))

## [1.13.0](https://github.com/rudderlabs/sqlconnect-go/compare/v1.12.0...v1.13.0) (2024-11-01)


### Features

* **redshift:** bump github.com/aws/aws-sdk-go-v2/service/redshiftdata from 1.29.4 to 1.30.1 ([#216](https://github.com/rudderlabs/sqlconnect-go/issues/216)) ([efefea6](https://github.com/rudderlabs/sqlconnect-go/commit/efefea6bed4a434227e8fc0fb221677dcea8aff8))
* **trino:** bump github.com/trinodb/trino-go-client from 0.316.0 to 0.317.0 ([#214](https://github.com/rudderlabs/sqlconnect-go/issues/214)) ([f11118d](https://github.com/rudderlabs/sqlconnect-go/commit/f11118d0caa07e0c137a6b867a8a1b1f3c19df18))


### Miscellaneous

* **deps:** bump cloud.google.com/go from 0.115.1 to 0.116.0 ([#222](https://github.com/rudderlabs/sqlconnect-go/issues/222)) ([c5c3025](https://github.com/rudderlabs/sqlconnect-go/commit/c5c302542c18039ef1008d21569449187daa78d4))
* **deps:** bump github.com/aws/aws-sdk-go-v2/config from 1.27.40 to 1.27.41 ([#211](https://github.com/rudderlabs/sqlconnect-go/issues/211)) ([1a35100](https://github.com/rudderlabs/sqlconnect-go/commit/1a35100a187fed341f3d841a2b82703c0898b94c))
* **deps:** bump github.com/aws/aws-sdk-go-v2/config from 1.27.41 to 1.28.1 ([#227](https://github.com/rudderlabs/sqlconnect-go/issues/227)) ([9f34b6f](https://github.com/rudderlabs/sqlconnect-go/commit/9f34b6fa85cc6d29c35ad6172cb8b69378e4224e))
* **deps:** bump github.com/rudderlabs/rudder-go-kit from 0.42.0 to 0.43.0 ([#213](https://github.com/rudderlabs/sqlconnect-go/issues/213)) ([1bfe41d](https://github.com/rudderlabs/sqlconnect-go/commit/1bfe41d74810070fb87809cec6345e28b3f61fea))
* **deps:** bump google.golang.org/api from 0.199.0 to 0.204.0 ([#226](https://github.com/rudderlabs/sqlconnect-go/issues/226)) ([c7e8b62](https://github.com/rudderlabs/sqlconnect-go/commit/c7e8b6286e4caf7d910b77e28e96fdb554f7c54f))
* **deps:** bump rudderlabs/pr-description-enforcer from 1.0.0 to 1.1.0 ([#209](https://github.com/rudderlabs/sqlconnect-go/issues/209)) ([4349e7f](https://github.com/rudderlabs/sqlconnect-go/commit/4349e7fcea5948521a5edda47e26948ac21c74d4))
* **redshift:** retry schema does not exist errors in list schemas ([#208](https://github.com/rudderlabs/sqlconnect-go/issues/208)) ([78a6d0a](https://github.com/rudderlabs/sqlconnect-go/commit/78a6d0a717684941c3531f301e33339de1188bc8))

## [1.12.0](https://github.com/rudderlabs/sqlconnect-go/compare/v1.11.1...v1.12.0) (2024-10-04)


### Features

* **bigquery:** bump cloud.google.com/go/bigquery from 1.62.0 to 1.63.1 ([#204](https://github.com/rudderlabs/sqlconnect-go/issues/204)) ([882d8b6](https://github.com/rudderlabs/sqlconnect-go/commit/882d8b667091df59cc766523e5e0c09a518d5fa5))
* **redshift:** bump github.com/aws/aws-sdk-go-v2/service/redshiftdata from 1.27.3 to 1.29.4 ([#206](https://github.com/rudderlabs/sqlconnect-go/issues/206)) ([408beec](https://github.com/rudderlabs/sqlconnect-go/commit/408beec63ea2ce80ac1c0064a4ab763c4cf096b0))


### Miscellaneous

* bump go version to 1.23 ([#205](https://github.com/rudderlabs/sqlconnect-go/issues/205)) ([84d0de7](https://github.com/rudderlabs/sqlconnect-go/commit/84d0de72bf9e0d040b75d2cfc0b4e51daf58a1d1))
* **deps:** bump github.com/aws/aws-sdk-go-v2/config from 1.27.35 to 1.27.40 ([#207](https://github.com/rudderlabs/sqlconnect-go/issues/207)) ([8a8f430](https://github.com/rudderlabs/sqlconnect-go/commit/8a8f430bef08ad7ec0a8ed90cd99dce6fbf5c5ec))
* **deps:** bump github.com/aws/aws-sdk-go-v2/service/sts from 1.30.8 to 1.31.3 ([#202](https://github.com/rudderlabs/sqlconnect-go/issues/202)) ([4d6aee0](https://github.com/rudderlabs/sqlconnect-go/commit/4d6aee01df76926b7f24110d4991ec6f7b4b8c4a))

## [1.11.1](https://github.com/rudderlabs/sqlconnect-go/compare/v1.11.0...v1.11.1) (2024-09-20)


### Bug Fixes

* **bigquery:** goqu dialect is not registered ([#190](https://github.com/rudderlabs/sqlconnect-go/issues/190)) ([40c292b](https://github.com/rudderlabs/sqlconnect-go/commit/40c292bb49d905040f0469e9400dea2c9a600c2b))


### Miscellaneous

* **deps:** bump github.com/aws/aws-sdk-go-v2/config from 1.27.27 to 1.27.35 ([#193](https://github.com/rudderlabs/sqlconnect-go/issues/193)) ([62eafea](https://github.com/rudderlabs/sqlconnect-go/commit/62eafea5afcc1f656e6e900397bc84968dd15b70))
* **deps:** bump github.com/rudderlabs/rudder-go-kit from 0.40.0 to 0.42.0 ([#185](https://github.com/rudderlabs/sqlconnect-go/issues/185)) ([b14ede5](https://github.com/rudderlabs/sqlconnect-go/commit/b14ede59fd1708b1f9d5395c7a258d0ccbea4e03))
* **deps:** bump google.golang.org/api from 0.197.0 to 0.198.0 ([#192](https://github.com/rudderlabs/sqlconnect-go/issues/192)) ([753c456](https://github.com/rudderlabs/sqlconnect-go/commit/753c45688de516532e886a9c19373ad835645a03))

## [1.11.0](https://github.com/rudderlabs/sqlconnect-go/compare/v1.10.1...v1.11.0) (2024-09-17)


### Features

* add support to provide query_tag for snowflake connection ([#188](https://github.com/rudderlabs/sqlconnect-go/issues/188)) ([27b3df9](https://github.com/rudderlabs/sqlconnect-go/commit/27b3df9b59806b3daec366a531d090c18188b995))

## [1.10.1](https://github.com/rudderlabs/sqlconnect-go/compare/v1.10.0...v1.10.1) (2024-09-13)


### Miscellaneous

* expression & goqu improvements ([#181](https://github.com/rudderlabs/sqlconnect-go/issues/181)) ([201389a](https://github.com/rudderlabs/sqlconnect-go/commit/201389af89bcac315ca8da7dfad2d96a4df5b898))

## [1.10.0](https://github.com/rudderlabs/sqlconnect-go/compare/v1.9.0...v1.10.0) (2024-09-12)


### Features

* **databricks:** bump github.com/databricks/databricks-sql-go from 1.6.0 to 1.6.1 ([#174](https://github.com/rudderlabs/sqlconnect-go/issues/174)) ([8cab1fd](https://github.com/rudderlabs/sqlconnect-go/commit/8cab1fdbb1fde4df74b8e81840bd154490c2f2e0))
* **snowflake:** bump github.com/snowflakedb/gosnowflake from 1.10.1 to 1.11.1 ([#171](https://github.com/rudderlabs/sqlconnect-go/issues/171)) ([e64ba77](https://github.com/rudderlabs/sqlconnect-go/commit/e64ba772de37547cfc3b3c1a959da9aac6329fe5))
* support dialect-aware query conditions ([#180](https://github.com/rudderlabs/sqlconnect-go/issues/180)) ([08906ee](https://github.com/rudderlabs/sqlconnect-go/commit/08906eedb00c205803b30e4e480b4802ef573c22))


### Miscellaneous

* all warehouses support views in ListTables ([#169](https://github.com/rudderlabs/sqlconnect-go/issues/169)) ([098a378](https://github.com/rudderlabs/sqlconnect-go/commit/098a378e9f57cc56697f9163d4c9873e2d2959b4))
* **deps:** bump github.com/aws/aws-sdk-go-v2/credentials from 1.17.27 to 1.17.32 ([#179](https://github.com/rudderlabs/sqlconnect-go/issues/179)) ([47afb2e](https://github.com/rudderlabs/sqlconnect-go/commit/47afb2ede6cb7411484edffb6314a562eb031ac5))
* **deps:** bump github.com/rudderlabs/rudder-go-kit from 0.36.2 to 0.40.0 ([#178](https://github.com/rudderlabs/sqlconnect-go/issues/178)) ([a4ee52e](https://github.com/rudderlabs/sqlconnect-go/commit/a4ee52e37a30574057ea09caf25f91084e27580b))
* **deps:** bump google.golang.org/api from 0.194.0 to 0.196.0 ([#177](https://github.com/rudderlabs/sqlconnect-go/issues/177)) ([aaee20d](https://github.com/rudderlabs/sqlconnect-go/commit/aaee20da26c5191b10bf8f0b875a7942f06ba98b))

## [1.9.0](https://github.com/rudderlabs/sqlconnect-go/compare/v1.8.0...v1.9.0) (2024-08-26)


### Features

* **trino:** bump github.com/trinodb/trino-go-client from 0.315.0 to 0.316.0 ([#167](https://github.com/rudderlabs/sqlconnect-go/issues/167)) ([6ec9892](https://github.com/rudderlabs/sqlconnect-go/commit/6ec9892a3049e80b15d5d40a58b54d168db73765))


### Bug Fixes

* invalid path for cleanup-test-schemas ([#163](https://github.com/rudderlabs/sqlconnect-go/issues/163)) ([0f5a676](https://github.com/rudderlabs/sqlconnect-go/commit/0f5a6763eb90474a0b35ad6a19d663398d516c21))


### Miscellaneous

* cleanup test schemas periodically ([#161](https://github.com/rudderlabs/sqlconnect-go/issues/161)) ([668e73f](https://github.com/rudderlabs/sqlconnect-go/commit/668e73f9d71fe7a114806f4217f6f4b2a8aee2bf))
* **deps:** bump github.com/aws/aws-sdk-go-v2/service/sts from 1.30.3 to 1.30.5 ([#166](https://github.com/rudderlabs/sqlconnect-go/issues/166)) ([154aae8](https://github.com/rudderlabs/sqlconnect-go/commit/154aae874da7130b0ce204d6530c0801f28c3e59))
* **deps:** bump github.com/samber/lo from 1.46.0 to 1.47.0 ([#165](https://github.com/rudderlabs/sqlconnect-go/issues/165)) ([2f1a72f](https://github.com/rudderlabs/sqlconnect-go/commit/2f1a72feac0af4ca3c254994635d8084f48b5a33))
* **deps:** bump google.golang.org/api from 0.189.0 to 0.194.0 ([#164](https://github.com/rudderlabs/sqlconnect-go/issues/164)) ([55aaa55](https://github.com/rudderlabs/sqlconnect-go/commit/55aaa553c848f80110093a7d8beb92244f744a11))

## [1.8.0](https://github.com/rudderlabs/sqlconnect-go/compare/v1.7.4...v1.8.0) (2024-08-20)


### Features

* **bigquery:** bump cloud.google.com/go/bigquery from 1.61.0 to 1.62.0 ([#149](https://github.com/rudderlabs/sqlconnect-go/issues/149)) ([44c5261](https://github.com/rudderlabs/sqlconnect-go/commit/44c5261095a7cfba48a459bb3a1dd1f91becbba0))
* **databricks:** bump github.com/databricks/databricks-sql-go from 1.5.7 to 1.6.0 ([#154](https://github.com/rudderlabs/sqlconnect-go/issues/154)) ([14852fe](https://github.com/rudderlabs/sqlconnect-go/commit/14852fe186ef68d7ad4ae5a6950cbafff6f7087b))


### Miscellaneous

* **deps:** bump github.com/dlclark/regexp2 from 1.11.2 to 1.11.4 ([#156](https://github.com/rudderlabs/sqlconnect-go/issues/156)) ([2cdf0a9](https://github.com/rudderlabs/sqlconnect-go/commit/2cdf0a92ffc3581f6ee0d54804276dc43326cece))
* **deps:** bump github.com/docker/docker from 26.1.4+incompatible to 26.1.5+incompatible in the go_modules group ([#159](https://github.com/rudderlabs/sqlconnect-go/issues/159)) ([b977026](https://github.com/rudderlabs/sqlconnect-go/commit/b977026151e9e32146a7c6e51fb81cf3fcbd55d5))
* **deps:** bump github.com/rudderlabs/rudder-go-kit from 0.35.1 to 0.36.2 ([#157](https://github.com/rudderlabs/sqlconnect-go/issues/157)) ([7c397be](https://github.com/rudderlabs/sqlconnect-go/commit/7c397be1baca90106c8ca3454c74b81273835799))
* **deps:** bump github.com/tidwall/gjson from 1.17.1 to 1.17.3 ([#155](https://github.com/rudderlabs/sqlconnect-go/issues/155)) ([7d02298](https://github.com/rudderlabs/sqlconnect-go/commit/7d02298bbf6bf2dc95db36b255583cbbc06b1ea3))

## [1.7.4](https://github.com/rudderlabs/sqlconnect-go/compare/v1.7.3...v1.7.4) (2024-07-30)


### Miscellaneous

* **deps:** bump github.com/docker/docker from 26.1.3+incompatible to 26.1.4+incompatible in the go_modules group ([#151](https://github.com/rudderlabs/sqlconnect-go/issues/151)) ([e9b0b68](https://github.com/rudderlabs/sqlconnect-go/commit/e9b0b68237c03014b17ba14eac97745c9f5c6f96))
* **deps:** bump github.com/rudderlabs/rudder-go-kit from 0.34.2 to 0.35.1 ([#148](https://github.com/rudderlabs/sqlconnect-go/issues/148)) ([8de9c7b](https://github.com/rudderlabs/sqlconnect-go/commit/8de9c7b36d6e4206d682722c40fa84624b0d688a))
* **deps:** bump google.golang.org/api from 0.188.0 to 0.189.0 ([#150](https://github.com/rudderlabs/sqlconnect-go/issues/150)) ([e9631fb](https://github.com/rudderlabs/sqlconnect-go/commit/e9631fb4429e86907bd194f6d216d9298e3ba0bf))

## [1.7.3](https://github.com/rudderlabs/sqlconnect-go/compare/v1.7.2...v1.7.3) (2024-07-29)


### Bug Fixes

* **redshift:** dialect#parserelationref doesn't honour enable_case_sensitive_identifier ([#146](https://github.com/rudderlabs/sqlconnect-go/issues/146)) ([359c230](https://github.com/rudderlabs/sqlconnect-go/commit/359c2304c54acccd7045dabaccf4bfe004cfe5f0))

## [1.7.2](https://github.com/rudderlabs/sqlconnect-go/compare/v1.7.1...v1.7.2) (2024-07-27)


### Miscellaneous

* passing application and login timeout for snowflake config ([#144](https://github.com/rudderlabs/sqlconnect-go/issues/144)) ([c92fd85](https://github.com/rudderlabs/sqlconnect-go/commit/c92fd85c9578054b4e2acaaf2d7a8369e8dbc1fd))

## [1.7.1](https://github.com/rudderlabs/sqlconnect-go/compare/v1.7.0...v1.7.1) (2024-07-24)


### Bug Fixes

* dialect quoting and normalisation inconsistencies ([#143](https://github.com/rudderlabs/sqlconnect-go/issues/143)) ([7a11657](https://github.com/rudderlabs/sqlconnect-go/commit/7a116576a86354585257a710e1497caacce6140a))


### Miscellaneous

* **redshift-data:** assert that rows affected are available after commit ([#141](https://github.com/rudderlabs/sqlconnect-go/issues/141)) ([6b64477](https://github.com/rudderlabs/sqlconnect-go/commit/6b644771f1f536187249c973432a86c155c5959a))

## [1.7.0](https://github.com/rudderlabs/sqlconnect-go/compare/v1.6.0...v1.7.0) (2024-07-22)


### Features

* add dialect#normaliseidentifier and dialect#parserelationref ([#120](https://github.com/rudderlabs/sqlconnect-go/issues/120)) ([31d700d](https://github.com/rudderlabs/sqlconnect-go/commit/31d700d5a6b92a9bf7f27945e96811636ddd0d65))
* **redshift:** add support for assuming an iam role for redshift ([#132](https://github.com/rudderlabs/sqlconnect-go/issues/132)) ([180a706](https://github.com/rudderlabs/sqlconnect-go/commit/180a7068b8b839f5fa763499514aa3a608ce628f))
* **redshift:** bump github.com/aws/aws-sdk-go-v2/service/redshiftdata from 1.27.1 to 1.27.3 ([#137](https://github.com/rudderlabs/sqlconnect-go/issues/137)) ([ec10cc4](https://github.com/rudderlabs/sqlconnect-go/commit/ec10cc476d1f8d698bf8814f5dc3d038563a39ec))


### Miscellaneous

* additional params for databricks driver ([#133](https://github.com/rudderlabs/sqlconnect-go/issues/133)) ([9c34f3f](https://github.com/rudderlabs/sqlconnect-go/commit/9c34f3f935dd84a614e96eb2b07dd5cd090aacff))

## [1.6.0](https://github.com/rudderlabs/sqlconnect-go/compare/v1.5.0...v1.6.0) (2024-07-08)


### Features

* add array data type support for legacy mappings in snowflake ([#123](https://github.com/rudderlabs/sqlconnect-go/issues/123)) ([b564a72](https://github.com/rudderlabs/sqlconnect-go/commit/b564a72a53e6f7fbe86ca149861d88ce62457149))
* **databricks:** bump github.com/databricks/databricks-sql-go from 1.5.6 to 1.5.7 ([#93](https://github.com/rudderlabs/sqlconnect-go/issues/93)) ([96770f4](https://github.com/rudderlabs/sqlconnect-go/commit/96770f4857a6547ab82f09e0cf6d1c66b10cdc7a))
* **redshift:** bump github.com/aws/aws-sdk-go-v2/service/redshiftdata from 1.25.8 to 1.27.1 ([#117](https://github.com/rudderlabs/sqlconnect-go/issues/117)) ([1dfb79d](https://github.com/rudderlabs/sqlconnect-go/commit/1dfb79d09a77625d8ab90351aef4ec33f160300b))


### Miscellaneous

* update code owners ([#124](https://github.com/rudderlabs/sqlconnect-go/issues/124)) ([8478198](https://github.com/rudderlabs/sqlconnect-go/commit/847819862f22b006114ce1f92bd5a5aae550f5b9))

## [1.5.0](https://github.com/rudderlabs/sqlconnect-go/compare/v1.4.1...v1.5.0) (2024-06-20)


### Features

* **redshift:** support external relations ([#108](https://github.com/rudderlabs/sqlconnect-go/issues/108)) ([737f1ed](https://github.com/rudderlabs/sqlconnect-go/commit/737f1ed44c2d974d2a293288126c4d0fd2750739))

## [1.4.1](https://github.com/rudderlabs/sqlconnect-go/compare/v1.4.0...v1.4.1) (2024-06-19)


### Bug Fixes

* **snowflake:** private keys provided through a textarea not being normalised properly ([#106](https://github.com/rudderlabs/sqlconnect-go/issues/106)) ([b15ffc5](https://github.com/rudderlabs/sqlconnect-go/commit/b15ffc524b4b56743a562fead8ec8f8621f1c8c0))

## [1.4.0](https://github.com/rudderlabs/sqlconnect-go/compare/v1.3.1...v1.4.0) (2024-06-18)


### Features

* **snowflake:** support key-pair authentication ([#103](https://github.com/rudderlabs/sqlconnect-go/issues/103)) ([011a7fd](https://github.com/rudderlabs/sqlconnect-go/commit/011a7fd19eae06c0c466756306f6ec58f45d0017))

## [1.3.1](https://github.com/rudderlabs/sqlconnect-go/compare/v1.3.0...v1.3.1) (2024-06-12)


### Bug Fixes

* listcolumns returns an empty list instead of an error in case the relation doesn't exist ([#99](https://github.com/rudderlabs/sqlconnect-go/issues/99)) ([bfe30c7](https://github.com/rudderlabs/sqlconnect-go/commit/bfe30c7b2a899175de89931d7375aa1e191a64a7))


### Miscellaneous

* **redshift:** add tests for non schema binding views ([#92](https://github.com/rudderlabs/sqlconnect-go/issues/92)) ([7c9398c](https://github.com/rudderlabs/sqlconnect-go/commit/7c9398c985afeeb69791061a3e40ccb0fe4783bb))

## [1.3.0](https://github.com/rudderlabs/sqlconnect-go/compare/v1.2.0...v1.3.0) (2024-06-07)


### Features

* **databricks:** bump github.com/databricks/databricks-sql-go from 1.5.5 to 1.5.6 ([#86](https://github.com/rudderlabs/sqlconnect-go/issues/86)) ([b20a89e](https://github.com/rudderlabs/sqlconnect-go/commit/b20a89e1eaa8a3377678a223270c1356cc47c4c2))
* **snowflake:** bump github.com/snowflakedb/gosnowflake from 1.10.0 to 1.10.1 ([#88](https://github.com/rudderlabs/sqlconnect-go/issues/88)) ([f210281](https://github.com/rudderlabs/sqlconnect-go/commit/f210281f04b0df5f8c6c66845811330c1133ed07))


### Bug Fixes

* **redshift:** listcolumns doesn't return any results for views with no schema binding ([#91](https://github.com/rudderlabs/sqlconnect-go/issues/91)) ([9489790](https://github.com/rudderlabs/sqlconnect-go/commit/9489790010455d84c60b7d6a04c649ad2cddb83a))

## [1.2.0](https://github.com/rudderlabs/sqlconnect-go/compare/v1.1.7...v1.2.0) (2024-05-20)


### Features

* **bigquery:** bump cloud.google.com/go/bigquery from 1.59.1 to 1.61.0 ([#56](https://github.com/rudderlabs/sqlconnect-go/issues/56)) ([30e3030](https://github.com/rudderlabs/sqlconnect-go/commit/30e303055c64a65179a295caa0d8d510e16a9466))
* **databricks:** bump github.com/databricks/databricks-sql-go from 1.5.3 to 1.5.4 ([#61](https://github.com/rudderlabs/sqlconnect-go/issues/61)) ([ec3fb29](https://github.com/rudderlabs/sqlconnect-go/commit/ec3fb29625866dc9c1f82e077b659af32795d824))
* **databricks:** bump github.com/databricks/databricks-sql-go from 1.5.4 to 1.5.5 ([#66](https://github.com/rudderlabs/sqlconnect-go/issues/66)) ([000e3b4](https://github.com/rudderlabs/sqlconnect-go/commit/000e3b4b926ff62c7c3527261fdf395c734fc560))
* **mysql:** bump github.com/go-sql-driver/mysql from 1.7.1 to 1.8.1 ([#11](https://github.com/rudderlabs/sqlconnect-go/issues/11)) ([de51b3a](https://github.com/rudderlabs/sqlconnect-go/commit/de51b3a3445fa06e942eb70cff5f74e9adbaa931))
* **redshift:** bump github.com/aws/aws-sdk-go-v2/service/redshiftdata from 1.25.4 to 1.25.7 ([#75](https://github.com/rudderlabs/sqlconnect-go/issues/75)) ([3036555](https://github.com/rudderlabs/sqlconnect-go/commit/3036555591b3273403a47ceb0d467f5275f86656))
* **snowflake:** bump github.com/snowflakedb/gosnowflake from 1.7.2 to 1.9.0 ([#33](https://github.com/rudderlabs/sqlconnect-go/issues/33)) ([5b926c8](https://github.com/rudderlabs/sqlconnect-go/commit/5b926c83908c7d99992ee2d892edbd1a526ec8e3))
* **snowflake:** bump snowflake to v1.10.0 ([#79](https://github.com/rudderlabs/sqlconnect-go/issues/79)) ([b205e59](https://github.com/rudderlabs/sqlconnect-go/commit/b205e59b30ab3b2505983b00559b58e5c71daa4f))
* **trino:** bump github.com/trinodb/trino-go-client from 0.313.0 to 0.315.0 ([#64](https://github.com/rudderlabs/sqlconnect-go/issues/64)) ([b15133b](https://github.com/rudderlabs/sqlconnect-go/commit/b15133b0429905024d5603abf6a41ead35f906ee))


### Miscellaneous

* **bigquery:** downgrade bigquery from 1.61.0 to 1.60.0 ([#77](https://github.com/rudderlabs/sqlconnect-go/issues/77)) ([eda4cf6](https://github.com/rudderlabs/sqlconnect-go/commit/eda4cf6de926667256969ed8d51d48abceb2ffea))
* bump bigquery to v1.61.0 ([#78](https://github.com/rudderlabs/sqlconnect-go/issues/78)) ([3ad5159](https://github.com/rudderlabs/sqlconnect-go/commit/3ad5159212b26e09753388504041157b952c1ed3))

## [1.1.7](https://github.com/rudderlabs/sqlconnect-go/compare/v1.1.6...v1.1.7) (2024-04-29)


### Miscellaneous

* **deps:** bump github.com/aws/aws-sdk-go-v2/config from 1.25.3 to 1.27.11 ([#60](https://github.com/rudderlabs/sqlconnect-go/issues/60)) ([e30bf0c](https://github.com/rudderlabs/sqlconnect-go/commit/e30bf0c7b398e3c2a089595e3cdc5e6aa4a335e1))
* **deps:** bump golangci/golangci-lint-action from 4 to 5 ([#59](https://github.com/rudderlabs/sqlconnect-go/issues/59)) ([22be313](https://github.com/rudderlabs/sqlconnect-go/commit/22be313b48f3e7fe2a36e68ef92ab4a5df4eef88))

## [1.1.6](https://github.com/rudderlabs/sqlconnect-go/compare/v1.1.5...v1.1.6) (2024-04-26)


### Miscellaneous

* use go 1.22 with toolchain ([#57](https://github.com/rudderlabs/sqlconnect-go/issues/57)) ([abbeb68](https://github.com/rudderlabs/sqlconnect-go/commit/abbeb68ebc242dccf35e1016e28d0718fb32bff5))

## [1.1.5](https://github.com/rudderlabs/sqlconnect-go/compare/v1.1.4...v1.1.5) (2024-04-26)


### Miscellaneous

* **databricks:** add configuration option for setting the default schema ([#54](https://github.com/rudderlabs/sqlconnect-go/issues/54)) ([17cdafc](https://github.com/rudderlabs/sqlconnect-go/commit/17cdafc80f53ecbe96be38ad171fbe0cb04464c5))
* **deps:** bump cloud.google.com/go from 0.112.1 to 0.112.2 ([#51](https://github.com/rudderlabs/sqlconnect-go/issues/51)) ([f19c0be](https://github.com/rudderlabs/sqlconnect-go/commit/f19c0be123b7f76c360a3f76ac5fb982cea820a9))
* **deps:** bump google.golang.org/api from 0.172.0 to 0.175.0 ([#52](https://github.com/rudderlabs/sqlconnect-go/issues/52)) ([8eeea74](https://github.com/rudderlabs/sqlconnect-go/commit/8eeea74b3b7a3f78d5a490de80321d83bd7b45d4))
* **deps:** bump rudder-go-kit to v0.29.0 ([#55](https://github.com/rudderlabs/sqlconnect-go/issues/55)) ([62df998](https://github.com/rudderlabs/sqlconnect-go/commit/62df998df6186ffa8f5bcfb84025f4b8fe3d8107))

## [1.1.4](https://github.com/rudderlabs/sqlconnect-go/compare/v1.1.3...v1.1.4) (2024-04-16)


### Bug Fixes

* redshift-data driver inconsistencies ([#45](https://github.com/rudderlabs/sqlconnect-go/issues/45)) ([9df88a6](https://github.com/rudderlabs/sqlconnect-go/commit/9df88a6707dff19d9a72b7e37053ac44ea246e70))


### Miscellaneous

* add CODEOWNERS file ([#46](https://github.com/rudderlabs/sqlconnect-go/issues/46)) ([55f395f](https://github.com/rudderlabs/sqlconnect-go/commit/55f395fe7f873af47e3635b6d06d0ad200790f42))
* **deps:** bump github.com/rudderlabs/rudder-go-kit from 0.24.0 to 0.27.0 ([#48](https://github.com/rudderlabs/sqlconnect-go/issues/48)) ([b0bd18e](https://github.com/rudderlabs/sqlconnect-go/commit/b0bd18e8741151b8b5ed131dc9dca5bc98e3bd70))
* **redshift-data:** add support for RetryMaxAttempts with default value set to 20 ([#50](https://github.com/rudderlabs/sqlconnect-go/issues/50)) ([15e0220](https://github.com/rudderlabs/sqlconnect-go/commit/15e0220d34a4850edeb83639de76bfc1bb5df2a9))

## [1.1.3](https://github.com/rudderlabs/sqlconnect-go/compare/v1.1.2...v1.1.3) (2024-04-09)


### Miscellaneous

* **bigquery:** add support for retrying jobRateLimitExceeded errors ([#39](https://github.com/rudderlabs/sqlconnect-go/issues/39)) ([314f5eb](https://github.com/rudderlabs/sqlconnect-go/commit/314f5eb31cd6128e012901eac193ff05f992a186))

## [1.1.2](https://github.com/rudderlabs/sqlconnect-go/compare/v1.1.1...v1.1.2) (2024-04-09)


### Bug Fixes

* **snowflake:** audiences stopped supporting views ([#43](https://github.com/rudderlabs/sqlconnect-go/issues/43)) ([3c5b7e5](https://github.com/rudderlabs/sqlconnect-go/commit/3c5b7e56d87d4ed1c5c70d5d0b27cc29028cc413))


### Miscellaneous

* **deps:** bump github.com/aws/aws-sdk-go-v2/credentials from 1.16.2 to 1.17.10 ([#37](https://github.com/rudderlabs/sqlconnect-go/issues/37)) ([19f7873](https://github.com/rudderlabs/sqlconnect-go/commit/19f78739bb1d8f4d866774280bfa02fbbfd36c3a))
* **deps:** bump github.com/aws/aws-sdk-go-v2/credentials from 1.17.10 to 1.17.11 ([#42](https://github.com/rudderlabs/sqlconnect-go/issues/42)) ([f84cb71](https://github.com/rudderlabs/sqlconnect-go/commit/f84cb7196d5f7109eb2520ba62fe0c6751baf40f))
* **deps:** bump github.com/aws/aws-sdk-go-v2/service/redshiftdata from 1.25.2 to 1.25.4 ([#36](https://github.com/rudderlabs/sqlconnect-go/issues/36)) ([2fe4a4d](https://github.com/rudderlabs/sqlconnect-go/commit/2fe4a4d86a1d8208bde38539ae584e6481d75592))
* **deps:** bump github.com/rudderlabs/rudder-go-kit from 0.23.3 to 0.24.0 ([#40](https://github.com/rudderlabs/sqlconnect-go/issues/40)) ([cc02180](https://github.com/rudderlabs/sqlconnect-go/commit/cc02180ad1a8f9da3edb00311d6f74bcb0e0bc20))

## [1.1.1](https://github.com/rudderlabs/sqlconnect-go/compare/v1.1.0...v1.1.1) (2024-04-01)


### Bug Fixes

* bigquery driver not honouring context while querying ([#34](https://github.com/rudderlabs/sqlconnect-go/issues/34)) ([653a194](https://github.com/rudderlabs/sqlconnect-go/commit/653a194ab0b5d1084ae80975b088c5ad73fb609e))


### Miscellaneous

* **databricks:** use full_data_type instead of data_type when listing columns ([#30](https://github.com/rudderlabs/sqlconnect-go/issues/30)) ([84b40fb](https://github.com/rudderlabs/sqlconnect-go/commit/84b40fbca57bd09a881d976b30381cfda3ad9f96))
* handle date and time data type mappings for postgres and redshift ([#32](https://github.com/rudderlabs/sqlconnect-go/issues/32)) ([3bab2e1](https://github.com/rudderlabs/sqlconnect-go/commit/3bab2e1031234ea342d73b940e33dac548031f01))

## [1.1.0](https://github.com/rudderlabs/sqlconnect-go/compare/v1.0.1...v1.1.0) (2024-03-26)


### Features

* add ssh tunneling support ([#26](https://github.com/rudderlabs/sqlconnect-go/issues/26)) ([7f8a686](https://github.com/rudderlabs/sqlconnect-go/commit/7f8a68686f4eae1f5bd5aeacd70da006f85808e6))
* introduce util.SplitStatements ([#14](https://github.com/rudderlabs/sqlconnect-go/issues/14)) ([4039fcc](https://github.com/rudderlabs/sqlconnect-go/commit/4039fccd94bce83ada025064e5de0cfe9363336e))
* redshift data driver ([#18](https://github.com/rudderlabs/sqlconnect-go/issues/18)) ([6555d97](https://github.com/rudderlabs/sqlconnect-go/commit/6555d9767cdfdfc112ca9c0ae7c0cd9c6abc783c))


### Miscellaneous

* **deps:** bump actions/setup-go from 3 to 5 ([#24](https://github.com/rudderlabs/sqlconnect-go/issues/24)) ([8bd2bd2](https://github.com/rudderlabs/sqlconnect-go/commit/8bd2bd2095096417ce1c38bd0aa9d41210e99712))
* **deps:** bump actions/stale from 5 to 9 ([#25](https://github.com/rudderlabs/sqlconnect-go/issues/25)) ([034f881](https://github.com/rudderlabs/sqlconnect-go/commit/034f881755645b6f627d6a7cce6fb4fc338508d9))
* **deps:** bump amannn/action-semantic-pull-request from 4 to 5 ([#23](https://github.com/rudderlabs/sqlconnect-go/issues/23)) ([b00a62e](https://github.com/rudderlabs/sqlconnect-go/commit/b00a62e053a58234cb2eee0a357dd50d51713888))
* **deps:** bump github.com/docker/docker ([#27](https://github.com/rudderlabs/sqlconnect-go/issues/27)) ([87f2a09](https://github.com/rudderlabs/sqlconnect-go/commit/87f2a09112ce255963291aab347c2ed81a562b8f))
* **deps:** bump github.com/rudderlabs/rudder-go-kit ([#22](https://github.com/rudderlabs/sqlconnect-go/issues/22)) ([00c6f0f](https://github.com/rudderlabs/sqlconnect-go/commit/00c6f0fce1c2d8cedfc252f4927c1ab5308b75a5))
* **deps:** bump github.com/rudderlabs/rudder-go-kit from 0.23.2 to 0.23.3 ([#29](https://github.com/rudderlabs/sqlconnect-go/issues/29)) ([8bbc3eb](https://github.com/rudderlabs/sqlconnect-go/commit/8bbc3eb6dbd021d54d0c8afd751a80a04ee6895b))
* **deps:** bump google.golang.org/api from 0.169.0 to 0.170.0 ([#21](https://github.com/rudderlabs/sqlconnect-go/issues/21)) ([c49e4e3](https://github.com/rudderlabs/sqlconnect-go/commit/c49e4e34b975c7d06ab2015a20c157cd0ce03879))
* **deps:** bump google.golang.org/api from 0.170.0 to 0.171.0 ([#28](https://github.com/rudderlabs/sqlconnect-go/issues/28)) ([0f7db9b](https://github.com/rudderlabs/sqlconnect-go/commit/0f7db9b3e4d210a38d045888c0ed9eb57a99275a))
* **deps:** bump google.golang.org/protobuf from 1.32.0 to 1.33.0 ([#15](https://github.com/rudderlabs/sqlconnect-go/issues/15)) ([f20b6c5](https://github.com/rudderlabs/sqlconnect-go/commit/f20b6c5727976d6a5727b86c69c6d0e720cf8ed8))
* respect catalog parameter in DB.ListColumns ([#16](https://github.com/rudderlabs/sqlconnect-go/issues/16)) ([11bf6b2](https://github.com/rudderlabs/sqlconnect-go/commit/11bf6b2efc9e566ecaba4780b4a47282ae7f5cb7))

## [1.0.1](https://github.com/rudderlabs/sqlconnect-go/compare/v1.0.0...v1.0.1) (2024-03-12)


### Miscellaneous

* **deps:** bump github.com/rudderlabs/rudder-go-kit ([#9](https://github.com/rudderlabs/sqlconnect-go/issues/9)) ([1f27788](https://github.com/rudderlabs/sqlconnect-go/commit/1f27788c4da796051c0b10e3a1ad203d2c4c8cd8))
* **deps:** bump github.com/stretchr/testify from 1.8.4 to 1.9.0 ([#12](https://github.com/rudderlabs/sqlconnect-go/issues/12)) ([45319cc](https://github.com/rudderlabs/sqlconnect-go/commit/45319cc58b62c52c9c58757794f772abc6cd3abb))
* **deps:** bump google.golang.org/api from 0.166.0 to 0.169.0 ([#10](https://github.com/rudderlabs/sqlconnect-go/issues/10)) ([e4aa239](https://github.com/rudderlabs/sqlconnect-go/commit/e4aa23987e6b697517238303a6e40be5ffac3f52))
* **deps:** bump the go_modules group group with 1 update ([#8](https://github.com/rudderlabs/sqlconnect-go/issues/8)) ([14d8f3f](https://github.com/rudderlabs/sqlconnect-go/commit/14d8f3fb51781fdb158989e52e6b47b42cb9e86d))

## 1.0.0 (2024-03-12)


### Features

* sqlconnect library ([#1](https://github.com/rudderlabs/sqlconnect-go/issues/1)) ([a6fadb5](https://github.com/rudderlabs/sqlconnect-go/commit/a6fadb57e125d397e2e43c78fa5d2df1ea9f2f37))
