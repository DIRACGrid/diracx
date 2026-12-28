# Changelog

## [0.10.0](https://github.com/DIRACGrid/diracx/compare/v0.9.0...v0.10.0) (2026-12-22)


### Features

* **core:** switch systems on and off as a whole ([#1428](https://github.com/DIRACGrid/diracx/issues/1428)) ([c414a85](https://github.com/DIRACGrid/diracx/commit/c414a859ab66a5afe501f99242c39ae2e6a92e3a)), refs [#1169](https://github.com/DIRACGrid/diracx/issues/1169)
* **db:** store and fetch content-addressed processes in TransformationDB ([#1117](https://github.com/DIRACGrid/diracx/issues/1117)) ([4c71b50](https://github.com/DIRACGrid/diracx/commit/4c71b50feeb6e980d618fbda1ac8b36843e642f5))
* **logic:** ingest CWL processes, flat per transformation ([#1118](https://github.com/DIRACGrid/diracx/issues/1118)) ([6fac9fd](https://github.com/DIRACGrid/diracx/commit/6fac9fd4fac8f609d07152e63e7af0cef754907c))
* **logic:** pack a transformation's inputs into parcels ([#1152](https://github.com/DIRACGrid/diracx/issues/1152)) ([9cf5c4d](https://github.com/DIRACGrid/diracx/commit/9cf5c4d163a835d9a88c33072337daa17c10a6a5))
* **tasks:** feeder sweep and FeedTransformationTask ([#1147](https://github.com/DIRACGrid/diracx/issues/1147)) ([3601abc](https://github.com/DIRACGrid/diracx/commit/3601abcc6697a8a76b49f6d1e51e64e49309dad5))
* **tasks:** schedule packer runs for active transformations ([#1153](https://github.com/DIRACGrid/diracx/issues/1153)) ([3584f6e](https://github.com/DIRACGrid/diracx/commit/3584f6ee77d24c9d8497324d72695994a9e54131)), refs [#1083](https://github.com/DIRACGrid/diracx/issues/1083)


### Bug Fixes

* **ci:** list direct dependencies as explicit in the pixi.lock summary ([#1421](https://github.com/DIRACGrid/diracx/issues/1421)) ([321d8d1](https://github.com/DIRACGrid/diracx/commit/321d8d117c361985ce6e98b4812f3a264f1196e6))
* **tasks:** give retry policies the exception the task raised ([#1416](https://github.com/DIRACGrid/diracx/issues/1416)) ([92cef5b](https://github.com/DIRACGrid/diracx/commit/92cef5b66b66c0f39e887d8bc222f15465cb1e44))

## [0.9.0](https://github.com/DIRACGrid/diracx/compare/v0.8.0...v0.9.0) (2026-12-08)


### Features

* allow to configure the sqlalchemy connection pool size and fix its handling ([#1090](https://github.com/DIRACGrid/diracx/issues/1090)) ([e2ef3b9](https://github.com/DIRACGrid/diracx/commit/e2ef3b98cdd3f019c4b61162ca27dbb35a7ab0ba))
* **core:** add a shared base for feeder and packer inputs ([#1209](https://github.com/DIRACGrid/diracx/issues/1209)) ([fb4ed69](https://github.com/DIRACGrid/diracx/commit/fb4ed69925f7dfa9dbf62ea97a298b2ea02d8766))
* **core:** allow to use a specific CA_PATH with OTEL ([#1217](https://github.com/DIRACGrid/diracx/issues/1217)) ([25d3800](https://github.com/DIRACGrid/diracx/commit/25d380006d092aa0cf0489d294d72ed18d523bb6))
* **db:** implement journaled counter operations ([#1164](https://github.com/DIRACGrid/diracx/issues/1164)) ([e8cea1c](https://github.com/DIRACGrid/diracx/commit/e8cea1c84db3f9181ed2a2e95b2411586a6e8785))
* **db:** split long IN lists into chunks ([#1176](https://github.com/DIRACGrid/diracx/issues/1176)) ([10a0164](https://github.com/DIRACGrid/diracx/commit/10a01645d6fda8835ad5805d7e4925bb3bd9f8f3))
* **logic:** feeder materialiser and Integer feeder ([#1146](https://github.com/DIRACGrid/diracx/issues/1146)) ([319ec18](https://github.com/DIRACGrid/diracx/commit/319ec18ffd40a42fa1fe2952e3b083fc875946fb))
* **logic:** plugins contract for feeders/packers ([#1186](https://github.com/DIRACGrid/diracx/issues/1186)) ([41edf65](https://github.com/DIRACGrid/diracx/commit/41edf6576d6c9538c89d83b89d2c65c79f4f59e4))


### Bug Fixes

* **core:** refuse malformed CWL documents instead of crashing ([#1245](https://github.com/DIRACGrid/diracx/issues/1245)) ([c0ad731](https://github.com/DIRACGrid/diracx/commit/c0ad73137a072e5973477ef7cea7832ecbe7e9e2))
* **deps:** make pre-commit pass with blacken-docs 1.21.0 (fixes [#1401](https://github.com/DIRACGrid/diracx/issues/1401)) ([#1402](https://github.com/DIRACGrid/diracx/issues/1402)) ([7221714](https://github.com/DIRACGrid/diracx/commit/7221714098ecfb224ab75066f29fc38b44044cf5))
* **gubbins:** make the Trivial packer follow the plugin contract ([#1262](https://github.com/DIRACGrid/diracx/issues/1262)) ([3d1c72b](https://github.com/DIRACGrid/diracx/commit/3d1c72bc024ce3358e58581fed81769f1d3f69a4))

## [0.8.0](https://github.com/DIRACGrid/diracx/compare/v0.7.0...v0.8.0) (2026-12-01)


### Features

* **core:** canonical identity of CWL processes ([#1114](https://github.com/DIRACGrid/diracx/issues/1114)) ([728b4d2](https://github.com/DIRACGrid/diracx/commit/728b4d243ce6f4bde2f40d45d3e0f1758119e839))
* **core:** feeder model ([266c1c2](https://github.com/DIRACGrid/diracx/commit/266c1c2c9fc353de172becc0dfa75be0f6f601a3))
* **core:** feeder model proposal ([#1144](https://github.com/DIRACGrid/diracx/issues/1144)) ([266c1c2](https://github.com/DIRACGrid/diracx/commit/266c1c2c9fc353de172becc0dfa75be0f6f601a3))
* **core:** feeder models proposal ([266c1c2](https://github.com/DIRACGrid/diracx/commit/266c1c2c9fc353de172becc0dfa75be0f6f601a3))
* **core:** packer proposal models ([#1149](https://github.com/DIRACGrid/diracx/issues/1149)) ([8d19be1](https://github.com/DIRACGrid/diracx/commit/8d19be1ebf5b4d1b079bfc84eb70cdbaf59fce96))
* **core:** provide hashing module for content-addressed and input objects ([#1154](https://github.com/DIRACGrid/diracx/issues/1154)) ([fd99234](https://github.com/DIRACGrid/diracx/commit/fd992340e7415486dec99e4efa3e11196bbe7141))
* **core:** what DiracX accepts in a submitted CWL process ([#1116](https://github.com/DIRACGrid/diracx/issues/1116)) ([8b3a4f9](https://github.com/DIRACGrid/diracx/commit/8b3a4f9676b1fbd1cd7c47c70cbe4134e9a7f34d))
* **db:** insert a workgraph and start it ([#1203](https://github.com/DIRACGrid/diracx/issues/1203)) ([59bc333](https://github.com/DIRACGrid/diracx/commit/59bc33379e5be7f16d2029fd876d478e8437a4ea))
* **db:** remove get_feeder_columns and adopt get_transformation method ([1300314](https://github.com/DIRACGrid/diracx/commit/130031464df97990bf7f7723e8abc8e9b79706aa))
* **db:** transformation feeder methods ([#1145](https://github.com/DIRACGrid/diracx/issues/1145)) ([1300314](https://github.com/DIRACGrid/diracx/commit/130031464df97990bf7f7723e8abc8e9b79706aa))
* **db:** TransformationDB queries for packing ([#1150](https://github.com/DIRACGrid/diracx/issues/1150)) ([1f9fe4f](https://github.com/DIRACGrid/diracx/commit/1f9fe4f0c55ddc32a47134b278f1d0c1b46d88e1))
* **gubbins:** add a Trivial packer, one parcel per input ([#1218](https://github.com/DIRACGrid/diracx/issues/1218)) ([48121f3](https://github.com/DIRACGrid/diracx/commit/48121f3a4c12f30f3bcd4924ad56063300366990))
* **logic:** added FixedSize packer ([#1151](https://github.com/DIRACGrid/diracx/issues/1151)) ([80f37ba](https://github.com/DIRACGrid/diracx/commit/80f37badda454f183368b639ca9e6b175ea9adcd))
* **logic:** compile and start a single-transformation workgraph ([#1204](https://github.com/DIRACGrid/diracx/issues/1204)) ([9a878db](https://github.com/DIRACGrid/diracx/commit/9a878db06a561e6c55018736e41c268ad1279d29))
* **tasks:** replace the dummy job executor with a dummy compute backend ([3368c13](https://github.com/DIRACGrid/diracx/commit/3368c13adc36fa598d7461c57c3e97c1c22b834f))


### Bug Fixes

* add project.urls metadata to all packages ([#1215](https://github.com/DIRACGrid/diracx/issues/1215)) ([e2d7a67](https://github.com/DIRACGrid/diracx/commit/e2d7a678ce4d89407629ad2e48cecb66f0b32a6d))
* **cli:** keep DIRAC's TransformationDB out of generate-helm-values ([#1251](https://github.com/DIRACGrid/diracx/issues/1251)) ([a103208](https://github.com/DIRACGrid/diracx/commit/a10320877c712d4e8f6b469f290ba28d55439415))
* **core:** tighten packer model validation and add packer entry point group ([#1170](https://github.com/DIRACGrid/diracx/issues/1170)) ([5e0a5b9](https://github.com/DIRACGrid/diracx/commit/5e0a5b94935ddc3d83d2c5e02c42545c008c9891))
* **deps:** update dependency fastapi to &gt;=0.151.0,&lt;0.152.0 ([#1127](https://github.com/DIRACGrid/diracx/issues/1127)) ([b4d2838](https://github.com/DIRACGrid/diracx/commit/b4d283880856cecaf87470515a5df499067cf41d))
* **deps:** update dependency pymysql to &lt;1.2.4 ([#1094](https://github.com/DIRACGrid/diracx/issues/1094)) ([000b334](https://github.com/DIRACGrid/diracx/commit/000b334938ec01ac53d1b79b1ad1fcc34ee8f013))
* make GubbinsJobDB.set_job_attributes update jobs again ([#1194](https://github.com/DIRACGrid/diracx/issues/1194)) ([fe97a81](https://github.com/DIRACGrid/diracx/commit/fe97a814586f70dbc11b20f99dcf998c494ebd0a))
* **tasks:** add async_exit_stack protection to the worker ([#1105](https://github.com/DIRACGrid/diracx/issues/1105)) ([ec7d509](https://github.com/DIRACGrid/diracx/commit/ec7d50970d6af072f9a919ad1313acc25acab29a))

## [0.7.0](https://github.com/DIRACGrid/diracx/compare/v0.6.1...v0.7.0) (2026-10-27)


### Features

* **db:** add TransformationDB schema (DX-ADR-004) ([#1074](https://github.com/DIRACGrid/diracx/issues/1074)) ([085ded6](https://github.com/DIRACGrid/diracx/commit/085ded6da690837bc420370ff32d5062878ae33d))


### Bug Fixes

* **deps:** allow pytest 9.1 ([#1124](https://github.com/DIRACGrid/diracx/issues/1124)) ([db1cab9](https://github.com/DIRACGrid/diracx/commit/db1cab95725739f1cb0bee52c1b035b25f4fb999))
* **deps:** update fastapi to 0.141 ([#1123](https://github.com/DIRACGrid/diracx/issues/1123)) ([b45afb1](https://github.com/DIRACGrid/diracx/commit/b45afb12cae549cc58d894ed54963244e3a31fef))
* return all sandboxes assigned to a job ([#1095](https://github.com/DIRACGrid/diracx/issues/1095)) ([5e22114](https://github.com/DIRACGrid/diracx/commit/5e22114e92ecaceb8ced527dcc6afc03c5fc1c4f))
* **routers:** find dependencies added when including a router ([#1125](https://github.com/DIRACGrid/diracx/issues/1125)) ([3223011](https://github.com/DIRACGrid/diracx/commit/3223011c5b8cc1d0a77636470ac40e76c19e9e36))

## [0.6.1](https://github.com/DIRACGrid/diracx/compare/v0.6.0...v0.6.1) (2026-10-09)


### Bug Fixes

* fix otel dependency such that extensions do not need to change ([#1061](https://github.com/DIRACGrid/diracx/issues/1061)) ([70826da](https://github.com/DIRACGrid/diracx/commit/70826da2d7428c1212b5901efbd0110cbea0d1bf))

## [0.6.0](https://github.com/DIRACGrid/diracx/compare/v0.5.0...v0.6.0) (2026-10-08)


### Features

* add OpenTelemetry and structured logs ([#1056](https://github.com/DIRACGrid/diracx/issues/1056)) ([c7dda4f](https://github.com/DIRACGrid/diracx/commit/c7dda4fe48d495d3130733c98e6bf0f718e479ae))

## [0.5.0](https://github.com/DIRACGrid/diracx/compare/v0.4.1...v0.5.0) (2026-09-29)


### Features

* render the ADRs as printable PDFs ([#1038](https://github.com/DIRACGrid/diracx/issues/1038)) ([fe50254](https://github.com/DIRACGrid/diracx/commit/fe50254992deaadb731edb85b805995562628aa5))
* support global OS prefix ([#922](https://github.com/DIRACGrid/diracx/issues/922)) ([6187929](https://github.com/DIRACGrid/diracx/commit/6187929d3b3140cd05f12144a3fee0d37d5e2403))


### Bug Fixes

* **pre-commit:** exclude markdown from ruff-format ([#1035](https://github.com/DIRACGrid/diracx/issues/1035)) ([5da9599](https://github.com/DIRACGrid/diracx/commit/5da95994c722241e2609fe76d0477abdbf78afc6))
* remove JobType and JobStatus from JobParameters ([#1050](https://github.com/DIRACGrid/diracx/issues/1050)) ([3702042](https://github.com/DIRACGrid/diracx/commit/3702042145043eee3ce49c33e29868095759a9e5))

## [0.4.1](https://github.com/DIRACGrid/diracx/compare/v0.4.0...v0.4.1) (2026-09-15)


### Bug Fixes

* **cli:** rename LegacyClientEnabled to FutureClientEnabled ([#1029](https://github.com/DIRACGrid/diracx/issues/1029)) ([49207d1](https://github.com/DIRACGrid/diracx/commit/49207d19d81b7764f0f8a58988ca7630aa38621f))

## [0.4.0](https://github.com/DIRACGrid/diracx/compare/v0.3.0...v0.4.0) (2026-09-03)


### Features

* add pilot database and router ([#570](https://github.com/DIRACGrid/diracx/issues/570)) ([503d3d2](https://github.com/DIRACGrid/diracx/commit/503d3d2160f7e8b405b7e1b735dbfd5128c958f1))
* **tasks:** add dummy job executor ([#995](https://github.com/DIRACGrid/diracx/issues/995)) ([712f32e](https://github.com/DIRACGrid/diracx/commit/712f32e9695610bba2f37de375bdf2f4a67195e6))


### Bug Fixes

* avoid 500 errors when job parameters cannot be stored ([#1007](https://github.com/DIRACGrid/diracx/issues/1007)) ([57541d1](https://github.com/DIRACGrid/diracx/commit/57541d1c520743cd7820e6f466a2ae4f0ea55c89))
* **dev:** wait for /api/health/ready before reporting local-start ready ([#1020](https://github.com/DIRACGrid/diracx/issues/1020)) ([fcb2649](https://github.com/DIRACGrid/diracx/commit/fcb2649c09b9e5e03a5b33f320bed7d19c9836a8))
* make redis a mandatory parameter of task_wrapper ([#1000](https://github.com/DIRACGrid/diracx/issues/1000)) ([777f8a7](https://github.com/DIRACGrid/diracx/commit/777f8a75583f91ba2ed55ea44b13bc3e2f55b2d5)), closes [#973](https://github.com/DIRACGrid/diracx/issues/973)
* minor fixes to the advanced tutorial ([#991](https://github.com/DIRACGrid/diracx/issues/991)) ([ea6f400](https://github.com/DIRACGrid/diracx/commit/ea6f40024735c24bb6e704761cbeb695976eb827))

## [0.3.0](https://github.com/DIRACGrid/diracx/compare/v0.2.0...v0.3.0) (2026-07-07)


### Features

* add rss router serving cached resource status ([#940](https://github.com/DIRACGrid/diracx/issues/940)) ([d214f90](https://github.com/DIRACGrid/diracx/commit/d214f9009b996471e15622266a1c6bcbcb3b82da))
* **core:** add AsyncCacheableSource and cacheable-source wiring ([#938](https://github.com/DIRACGrid/diracx/issues/938)) ([8b944bf](https://github.com/DIRACGrid/diracx/commit/8b944bf7015dcf8dd4d8fface980db4bfc3ec959))
* **db:** bulk all-VO read queries for ResourceStatusDB ([#939](https://github.com/DIRACGrid/diracx/issues/939)) ([cf16090](https://github.com/DIRACGrid/diracx/commit/cf160903dbc86e966b00c328c24131e227c7c138))


### Bug Fixes

* avoid httpx2 verify=&lt;str&gt; deprecation in the client auth patches ([#952](https://github.com/DIRACGrid/diracx/issues/952)) ([5cb782e](https://github.com/DIRACGrid/diracx/commit/5cb782e3bb8b1a87173561a7f0c0009a91adb51e))
* migrate HTTP client usage to httpx2 ([#948](https://github.com/DIRACGrid/diracx/issues/948)) ([88a5deb](https://github.com/DIRACGrid/diracx/commit/88a5deb157d2308096c718f0c76fc61d1ca9ade1))

## [0.2.0](https://github.com/DIRACGrid/diracx/compare/v0.1.1...v0.2.0) (2026-06-15)


### Features

* **core:** add AsyncTwoLevelCache ([#936](https://github.com/DIRACGrid/diracx/issues/936)) ([2a36667](https://github.com/DIRACGrid/diracx/commit/2a36667bd3e2ed64cd305e425aa7fbdf339f7f3d))


### Bug Fixes

* clean up AuthDB refresh tokens by dropping partitions ([#929](https://github.com/DIRACGrid/diracx/issues/929)) ([6d16991](https://github.com/DIRACGrid/diracx/commit/6d16991bc2c82bccddce11549e65cecf42bbd068))
* **routers:** parse If-Modified-Since as GMT and extract apply_cache_headers ([#937](https://github.com/DIRACGrid/diracx/issues/937)) ([bb62ea8](https://github.com/DIRACGrid/diracx/commit/bb62ea8d7cf934205cb7353809ab221a96e72d72))
* use 'private' for jose keyword argument in as_dict ([#944](https://github.com/DIRACGrid/diracx/issues/944)) ([f9457c3](https://github.com/DIRACGrid/diracx/commit/f9457c34a3705a0dad718a6818bbbf42c5e9b3ad))

## [0.1.1](https://github.com/DIRACGrid/diracx/compare/v0.1.0...v0.1.1) (2026-06-10)


### Features

* add documentation for diracx container deployment ([#851](https://github.com/DIRACGrid/diracx/issues/851)) ([0b56b80](https://github.com/DIRACGrid/diracx/commit/0b56b80b372a436aee5570faf4ad3f32918e06ee))


### Bug Fixes

* rename the pth file to make sure it is parsed after editable install pth ([#921](https://github.com/DIRACGrid/diracx/issues/921)) ([5883c3f](https://github.com/DIRACGrid/diracx/commit/5883c3f29f56a639b8493ca3f6cc995dad6fab0b))
* setup pixi in the deployment ci ([#912](https://github.com/DIRACGrid/diracx/issues/912)) ([a27e79b](https://github.com/DIRACGrid/diracx/commit/a27e79b733197d474954dbf4e1a8b10a049346b2))


### Miscellaneous Chores

* release 0.1.1 ([0da77e0](https://github.com/DIRACGrid/diracx/commit/0da77e066fd0a8d99d505adaa5b1f359a196a6fd))

## [0.1.0](https://github.com/DIRACGrid/diracx/compare/v0.0.14...v0.1.0) (2026-05-06)


### Features

* correct logging message ([#911](https://github.com/DIRACGrid/diracx/issues/911)) ([8e4bdff](https://github.com/DIRACGrid/diracx/commit/8e4bdff204d88c54ee2240f5cb4c289139eed54b))


### Bug Fixes

* correct the settings for OTEL and add logging in the scheduler ([#904](https://github.com/DIRACGrid/diracx/issues/904)) ([11bf695](https://github.com/DIRACGrid/diracx/commit/11bf695c514c5c59e2e5925e471ae6c25be166ee))
* handle device flow errors ([#906](https://github.com/DIRACGrid/diracx/issues/906)) ([9f4828c](https://github.com/DIRACGrid/diracx/commit/9f4828c8abbb0ca17353c00f103c549e0b5350ae))
* stop using UPGRADE_REQUIRED for client version check ([#902](https://github.com/DIRACGrid/diracx/issues/902)) ([346e522](https://github.com/DIRACGrid/diracx/commit/346e5221745846636604b134edffc279388a7f53))

## [0.0.14](https://github.com/DIRACGrid/diracx/compare/v0.0.13...v0.0.14) (2026-04-16)


### Features

* add Docker image for tasks ([#887](https://github.com/DIRACGrid/diracx/issues/887)) ([bbd2f5d](https://github.com/DIRACGrid/diracx/commit/bbd2f5da5626e1901f2e79ac8a2e13b795dbf48e))
* add RSS data models (SQLAlchemy + Pydantic) ([#857](https://github.com/DIRACGrid/diracx/issues/857)) ([d8805ea](https://github.com/DIRACGrid/diracx/commit/d8805eaaefff471a1afcc2788c0ac3d4e2d9c0c8))


### Bug Fixes

* drop support for EdDSA keys ([#885](https://github.com/DIRACGrid/diracx/issues/885)) ([a3ff003](https://github.com/DIRACGrid/diracx/commit/a3ff003a6a54686df03afcf6c74c2da30487d283))


### Miscellaneous Chores

* release 0.0.14 ([e43cd50](https://github.com/DIRACGrid/diracx/commit/e43cd50923cfbf3067a6c6ca594d060fe8ac60a8))

## [0.0.13](https://github.com/DIRACGrid/diracx/compare/v0.0.12...v0.0.13) (2026-04-14)


### Features

* add diracx-tasks ([#842](https://github.com/DIRACGrid/diracx/issues/842)) ([63d3a01](https://github.com/DIRACGrid/diracx/commit/63d3a011adaee1da3d892dc2be39b40d6b05c161))
* add task to clean sandbox store ([#883](https://github.com/DIRACGrid/diracx/issues/883)) ([ab38f04](https://github.com/DIRACGrid/diracx/commit/ab38f040aa120e8fb03109bfd8c7a8c9e0326cc9))
* **core:** strict UTC datetime validation for pydantic models ([#477](https://github.com/DIRACGrid/diracx/issues/477)) ([ed3d934](https://github.com/DIRACGrid/diracx/commit/ed3d934ceb34e587f0f8746ca3978337d86e5e1d))


### Bug Fixes

* **core:** preserve GUID case in replica map validation ([#880](https://github.com/DIRACGrid/diracx/issues/880)) ([c6f0a37](https://github.com/DIRACGrid/diracx/commit/c6f0a37ae7d8198aebef8b1f90a9f965b384e866))


### Miscellaneous Chores

* release 0.0.13 ([2a49bc8](https://github.com/DIRACGrid/diracx/commit/2a49bc86ef0b9be601b9db8e10d59869bc944baa))

## [0.0.12](https://github.com/DIRACGrid/diracx/compare/v0.0.11...v0.0.12) (2026-04-01)


### Features

* replace container base images with pixi-managed environments ([#810](https://github.com/DIRACGrid/diracx/issues/810)) ([7cae3ca](https://github.com/DIRACGrid/diracx/commit/7cae3ca756a6356607a4590a6ada8f1c44cd0207))


### Bug Fixes

* remove source dir mounts from integration tests ([#864](https://github.com/DIRACGrid/diracx/issues/864)) ([07c549d](https://github.com/DIRACGrid/diracx/commit/07c549d6735cbd6574b6df1e81c0bcd44428642e))


### Miscellaneous Chores

* release 0.0.12 ([05ec538](https://github.com/DIRACGrid/diracx/commit/05ec5380257f9dd46aa14fd23602b8244b08b89d))

## [0.0.11](https://github.com/DIRACGrid/diracx/compare/v0.0.10...v0.0.11) (2026-03-24)


### Features

* authdb tables cleanup ([#815](https://github.com/DIRACGrid/diracx/issues/815)) ([3e495e1](https://github.com/DIRACGrid/diracx/commit/3e495e11893cd14e0a3612ca175e46f16e6ae2d1))

## [0.0.10](https://github.com/DIRACGrid/diracx/compare/v0.0.9...v0.0.10) (2026-02-26)


### Bug Fixes

* EdDSA to Ed25519 token migration ([#786](https://github.com/DIRACGrid/diracx/issues/786)) ([84c7651](https://github.com/DIRACGrid/diracx/commit/84c7651eb644947009f10ce3fa3ce4a788a9b8a7))
* optimize sandbox cleaning performance ([#796](https://github.com/DIRACGrid/diracx/issues/796)) ([9dd0b39](https://github.com/DIRACGrid/diracx/commit/9dd0b39c5e56fcb58d09bfddce79da3d965a7b3d))


### Performance Improvements

* use sargable (Search ARGument ABLE) range predicates for datetime search filters ([#809](https://github.com/DIRACGrid/diracx/issues/809)) ([c94dad5](https://github.com/DIRACGrid/diracx/commit/c94dad5cb7ba18444ca9c591015057943feec4d5))

## [0.0.9](https://github.com/DIRACGrid/diracx/compare/v0.0.8...v0.0.9) (2026-02-17)


### Features

* auto-convert PR to draft on changes requested ([#770](https://github.com/DIRACGrid/diracx/issues/770)) ([f6cef6f](https://github.com/DIRACGrid/diracx/commit/f6cef6f7f98c148c4447b55b976ac2fc1b76dbda))
* use artifact-based approach for draft-on-changes-requested workflow ([#773](https://github.com/DIRACGrid/diracx/issues/773)) ([e84ed6f](https://github.com/DIRACGrid/diracx/commit/e84ed6fd8e63f87fb729cb50bcfc5467f7fee3d3))


### Bug Fixes

* include LICENSE file in sub-package sdists and wheels ([#776](https://github.com/DIRACGrid/diracx/issues/776)) ([9073611](https://github.com/DIRACGrid/diracx/commit/9073611ed9acfc64621b21b7d401de4ab847c5b5))
* reference reusable workflow from .github repo ([#774](https://github.com/DIRACGrid/diracx/issues/774)) ([9b967b1](https://github.com/DIRACGrid/diracx/commit/9b967b1e2600a370f0d16a1650e8c1b8f9a96a3d))
* use PAT and API-based PR lookup for draft conversion ([#772](https://github.com/DIRACGrid/diracx/issues/772)) ([ee1095b](https://github.com/DIRACGrid/diracx/commit/ee1095bb96a9c63ea3436c96a31664c374f85a2b))


### Miscellaneous Chores

* release 0.0.9 ([26efc44](https://github.com/DIRACGrid/diracx/commit/26efc441de387202d3050db73f17ce9852520be0))

## [0.0.8](https://github.com/DIRACGrid/diracx/compare/v0.0.7...v0.0.8) (2026-02-02)


### Features

* allow git commit hash usage in config source revision ([#726](https://github.com/DIRACGrid/diracx/issues/726)) ([8b8b687](https://github.com/DIRACGrid/diracx/commit/8b8b687dc7a72a5a3bb904a338969351e64e6173))
* disallow relative paths with any depth other than zero ([82e7d15](https://github.com/DIRACGrid/diracx/commit/82e7d15effdf3b7d6807b9d287ca7f0549402f6e))


### Bug Fixes

* add ci skip settings-doc-check ([ccb1f48](https://github.com/DIRACGrid/diracx/commit/ccb1f489902a45ceea2524ec3213968641db5e2e))
* added a StrEnum for Entrypoints to avoid spelling mistakes ([#744](https://github.com/DIRACGrid/diracx/issues/744)) ([19bfadc](https://github.com/DIRACGrid/diracx/commit/19bfadc1c473626dfe9f3a6489248c098056186e))
* annoying wrapper script ([ccb1f48](https://github.com/DIRACGrid/diracx/commit/ccb1f489902a45ceea2524ec3213968641db5e2e))
* cleanups ([ccb1f48](https://github.com/DIRACGrid/diracx/commit/ccb1f489902a45ceea2524ec3213968641db5e2e))
* cs conversion takes into account all the parent classes ([#753](https://github.com/DIRACGrid/diracx/issues/753)) ([b742a34](https://github.com/DIRACGrid/diracx/commit/b742a34150d9d925460de4db2c5eba0cb5eafd49))
* format ([0440a9c](https://github.com/DIRACGrid/diracx/commit/0440a9cecba1b2302630b5aae707b6162954332d))
* format settings doc files ([ccb1f48](https://github.com/DIRACGrid/diracx/commit/ccb1f489902a45ceea2524ec3213968641db5e2e))
* formatting ([0440a9c](https://github.com/DIRACGrid/diracx/commit/0440a9cecba1b2302630b5aae707b6162954332d))
* formatting and remove caching ([4ed2709](https://github.com/DIRACGrid/diracx/commit/4ed2709980338cb0e423ef5630bdf6796e4c7250))
* improve pytest-integration debugging output ([#740](https://github.com/DIRACGrid/diracx/issues/740)) ([d691175](https://github.com/DIRACGrid/diracx/commit/d691175438db532bd833ceecf1ad36ea3de29a5d))
* reorder imports ([4ed2709](https://github.com/DIRACGrid/diracx/commit/4ed2709980338cb0e423ef5630bdf6796e4c7250))
* set exclude=True on computed field ([4ed2709](https://github.com/DIRACGrid/diracx/commit/4ed2709980338cb0e423ef5630bdf6796e4c7250))
* skip CI on release-please PRs ([#759](https://github.com/DIRACGrid/diracx/issues/759)) ([f236f61](https://github.com/DIRACGrid/diracx/commit/f236f6185db30c0a7faa7fce7f280697484087eb)), closes [#685](https://github.com/DIRACGrid/diracx/issues/685)
* update tasks ([ccb1f48](https://github.com/DIRACGrid/diracx/commit/ccb1f489902a45ceea2524ec3213968641db5e2e))
* use batched DB deletes with SKIP LOCKED for sandbox cleanup ([#739](https://github.com/DIRACGrid/diracx/issues/739)) ([584d4e6](https://github.com/DIRACGrid/diracx/commit/584d4e62a87d1b2ffbf739e80fe44f9c0fb92c9a))
* well that didn't work ([ccb1f48](https://github.com/DIRACGrid/diracx/commit/ccb1f489902a45ceea2524ec3213968641db5e2e))


### Miscellaneous Chores

* release 0.0.8 ([80f1a37](https://github.com/DIRACGrid/diracx/commit/80f1a376d8e9e51fab4f6b45d1e5bf66e73f8d4e))

## [0.0.7](https://github.com/DIRACGrid/diracx/compare/v0.0.6...v0.0.7) (2026-01-20)


### Bug Fixes

* add logging and retry for cache population failures ([#736](https://github.com/DIRACGrid/diracx/issues/736)) ([b899a8d](https://github.com/DIRACGrid/diracx/commit/b899a8d207a42b232fbe4062f329a32d64c37ec3))
* require fastapi&gt;=0.121.0 for Depends scope parameter ([#737](https://github.com/DIRACGrid/diracx/issues/737)) ([fb15f9c](https://github.com/DIRACGrid/diracx/commit/fb15f9c5bb9d36568e37f0fae7a2a78995f02d51))

## [0.0.6](https://github.com/DIRACGrid/diracx/compare/v0.0.5...v0.0.6) (2026-01-20)


### Bug Fixes

* use correct argument name for update_chart_version.py ([84390f0](https://github.com/DIRACGrid/diracx/commit/84390f0ec66bae4db342864da52810b26955c4bd))

## [0.0.5](https://github.com/DIRACGrid/diracx/compare/v0.0.4...v0.0.5) (2026-01-20)


### Features

* add logging for error conditions and edge cases ([#734](https://github.com/DIRACGrid/diracx/issues/734)) ([2c8b5c6](https://github.com/DIRACGrid/diracx/commit/2c8b5c682f17270e341deaf23cd4a7b4b7c4dd0a))
* extend update_chart_version.py for downstream charts ([#731](https://github.com/DIRACGrid/diracx/issues/731)) ([b1a293b](https://github.com/DIRACGrid/diracx/commit/b1a293b01ad062d162afdfb5377a76c95eb09913))


### Bug Fixes

* use YAML parser for chart version to handle comments ([9516971](https://github.com/DIRACGrid/diracx/commit/95169716206bb476f450fff8fd228ada649fef5b))


### Miscellaneous Chores

* release 0.0.5 ([c0f166b](https://github.com/DIRACGrid/diracx/commit/c0f166bf29e1ed0ac2b5aa89ebb39ac60cfe23d3))

## [0.0.4](https://github.com/DIRACGrid/diracx/compare/v0.0.3...v0.0.4) (2026-01-19)


### Bug Fixes

* use extension-aware Config discovery in testing fixture ([#727](https://github.com/DIRACGrid/diracx/issues/727)) ([49d0fb8](https://github.com/DIRACGrid/diracx/commit/49d0fb8c2718a5668f330219025832365119d15d))

## [0.0.3](https://github.com/DIRACGrid/diracx/compare/v0.0.2...v0.0.3) (2026-01-19)


### Features

* add gubbins-charts Helm chart for gubbins extension ([#691](https://github.com/DIRACGrid/diracx/issues/691)) ([649f318](https://github.com/DIRACGrid/diracx/commit/649f318daa8eeaec177cfde4bc2830a2a89a9058))


### Bug Fixes

* do not use Any from pyparsing ([#725](https://github.com/DIRACGrid/diracx/issues/725)) ([b3873a1](https://github.com/DIRACGrid/diracx/commit/b3873a1d8859b670ac61e4d124a91a38f2e9c807))
* ensure database commits complete before HTTP responses ([#722](https://github.com/DIRACGrid/diracx/issues/722)) ([4685790](https://github.com/DIRACGrid/diracx/commit/46857909b9259c13e8603b2cbaecb212d3229784))
* exclude CHANGELOG.md from mdformat ([639026a](https://github.com/DIRACGrid/diracx/commit/639026a19605afd8ae94c67f36bd90b5c381b45b))
* move cern-specific config option from diracx to lhcbdiracx ([#694](https://github.com/DIRACGrid/diracx/issues/694)) ([927d51b](https://github.com/DIRACGrid/diracx/commit/927d51bb8cf21b5e4f82c53b7e04bf0e72435806))
* support additional config hints ([#690](https://github.com/DIRACGrid/diracx/issues/690)) ([c265a47](https://github.com/DIRACGrid/diracx/commit/c265a47363850662502bb7f0fb8ebbbe94893e85))


### Miscellaneous Chores

* release 0.0.3 ([dbc726c](https://github.com/DIRACGrid/diracx/commit/dbc726c2e6ac1ed5555b8144b01fea71b5e897ba))

## [0.0.2](https://github.com/DIRACGrid/diracx/compare/v0.0.1...v0.0.2) (2025-10-22)

### Bug Fixes

- correct release-please integration in deployment workflow ([#683](https://github.com/DIRACGrid/diracx/issues/683)) ([0084328](https://github.com/DIRACGrid/diracx/commit/00843286b49a2a075226ad47af746d03b9413d60))

## [0.0.1](https://github.com/DIRACGrid/diracx/compare/v0.0.1...v0.0.1) (2025-10-22)

### Features

- DiracX is here! This is the companion release of DIRAC v9 and the first non-prerelease version of DiracX.

### Miscellaneous Chores

- release 0.0.1 ([615014d](https://github.com/DIRACGrid/diracx/commit/615014dcf87d985c7b286b1c8d94e4c4520d8463))
