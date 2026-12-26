# Changelog

## [0.18.0](https://github.com/dcc-mcp/cuemesh/compare/v0.17.0...v0.18.0) (2026-12-26)


### Features

* **federation:** wire Claude native resume and tighten resume parity guards ([e9ff5d1](https://github.com/dcc-mcp/cuemesh/commit/e9ff5d1403d38ae8ef92e7bf015c0be569192099))
* **federation:** wire Claude native resume and tighten resume parity guards ([b2238c5](https://github.com/dcc-mcp/cuemesh/commit/b2238c51d9a895a60506448803980b3ed5d590da))
* **live:** add liveVideoV1 negotiation contract and fixtures ([57d86e5](https://github.com/dcc-mcp/cuemesh/commit/57d86e5bb34b4d73bb24a23dc5d0f77ab6532ba2))
* **live:** add liveVideoV1 negotiation contract and fixtures ([54a806a](https://github.com/dcc-mcp/cuemesh/commit/54a806a39e6ba9df87032aeaeb4f4c378cb72cf8)), closes [#197](https://github.com/dcc-mcp/cuemesh/issues/197)
* **mesh:** pin execution nodes and enforce human approvals ([3cd1d32](https://github.com/dcc-mcp/cuemesh/commit/3cd1d328480587a9107bd0a02b282136d0d27f74))
* **mesh:** pin execution nodes and enforce human approvals ([e7ecea1](https://github.com/dcc-mcp/cuemesh/commit/e7ecea1cd5393037057fc32c03a15ae59608c33e))
* **policy:** verify bidirectional runtime permission and approval sync ([294707f](https://github.com/dcc-mcp/cuemesh/commit/294707fa3f941e39c034f8a208f0320eec2f5cd0))
* **policy:** verify bidirectional runtime permission and approval sync ([7e35f7d](https://github.com/dcc-mcp/cuemesh/commit/7e35f7dfeaf920c77bb851f0d2121ecdc8476597))
* **runtime:** prefer task-scoped Git worktrees for repository runs ([df36009](https://github.com/dcc-mcp/cuemesh/commit/df360093d5c73f34b7607b4e32b243113d0412f8))
* **runtime:** prefer task-scoped Git worktrees for repository runs ([e8a72c1](https://github.com/dcc-mcp/cuemesh/commit/e8a72c19681690b14722f53cc31a7015de6eaab2))
* **scheduler:** add explicit ordered runtime fallback for runs ([#196](https://github.com/dcc-mcp/cuemesh/issues/196)) ([65495e6](https://github.com/dcc-mcp/cuemesh/commit/65495e64ca590774063cc21e6c79ee56962cdeb5))
* **server:** expose structured command execution receipts ([804a494](https://github.com/dcc-mcp/cuemesh/commit/804a494814ccdb7942fe9765b6109478352b40b6))
* **server:** expose structured command execution receipts ([ffa2a12](https://github.com/dcc-mcp/cuemesh/commit/ffa2a12398fbb4a7e45f878cbed2f20f675f15e3))


### Bug Fixes

* **approvals:** gate voice decisions and scope runtime approvals ([6617bb0](https://github.com/dcc-mcp/cuemesh/commit/6617bb08743f70ab0ab3655c173b3a78e98b3735))
* **approvals:** isolate test accounts and allow owner cross-scope decisions ([334707e](https://github.com/dcc-mcp/cuemesh/commit/334707e4016922c250884c0e55b729d1fac36a99))
* **approvals:** normalize HTTP decision status and scope approval listing ([73451e9](https://github.com/dcc-mcp/cuemesh/commit/73451e914540631345f083864175cfd75c8f90c8))
* **federation:** guard post-turn binding refresh with conditional generation write ([6a89a35](https://github.com/dcc-mcp/cuemesh/commit/6a89a35418fda82e770f4d63ecb057d0d50d3988))
* **federation:** preserve native resume cwd and enforce mismatch guards across runtimes ([0c9c0db](https://github.com/dcc-mcp/cuemesh/commit/0c9c0db55889e706c2f60557db8b68b7bd20453e))
* **live:** serialize video state transitions and refine capability matching ([fa23f80](https://github.com/dcc-mcp/cuemesh/commit/fa23f80ccc8252904d809e6e3e802d3437ae687a))
* **mesh:** enforce owner approvals and worker node contracts ([b29fbd0](https://github.com/dcc-mcp/cuemesh/commit/b29fbd06683f17c03c3c808c1653cdd00fd867dc))
* **policy:** clear imported native policy on Start Fresh and format tests ([00a36f7](https://github.com/dcc-mcp/cuemesh/commit/00a36f7df441544602f481a0112ab5db8cae9cf8))
* **policy:** enforce revocation gate inside prepare_turn for keyed callers ([e57b194](https://github.com/dcc-mcp/cuemesh/commit/e57b1941f147ee6d59ae27ba18d35084350e8fdf))
* **policy:** harden readback CAS, revocation gate, snapshot replace, and fixtures ([ab1f88d](https://github.com/dcc-mcp/cuemesh/commit/ab1f88d62fa10cf5bd1f328b48cdc871f70a0bf9))
* **policy:** isolate test accounts, close revoke/readback edge cases, avoid TOCTOU ([1b3d750](https://github.com/dcc-mcp/cuemesh/commit/1b3d75009219c95545a299fc214480ccaf14bc8c))
* **policy:** revalidate pre-resolved plans before codex dispatch and commit state ([4bf6541](https://github.com/dcc-mcp/cuemesh/commit/4bf6541cdd1dd35c36969f4e077f4af0fec2adac))
* **relay:** pin inferred execution target before remote dispatch ([f7c30c6](https://github.com/dcc-mcp/cuemesh/commit/f7c30c6cc6db0790c49bfb104b2bf4123fd3f3b6))
* **runtime:** bind worktree cwd in memory and recheck base on reclaim ([04be5c7](https://github.com/dcc-mcp/cuemesh/commit/04be5c74624e5f89df4a4824f5cacf4255ab3c7f))
* **runtime:** enforce replay contracts on receipt fallback ([f7395e9](https://github.com/dcc-mcp/cuemesh/commit/f7395e9362b8a49d66caae50e9c1be942042c0c7))
* **runtime:** enforce worktree cwd, branch exclusion, and fallback handling ([0c0c2dd](https://github.com/dcc-mcp/cuemesh/commit/0c0c2ddcaaf5250668b288b6cc2db8c74c09374e))
* **runtime:** keep admission contracts on idempotent replay ([753b9c1](https://github.com/dcc-mcp/cuemesh/commit/753b9c1f0957920dac726f35b0de247ead5ccef8))
* **runtime:** map stale DCC skill targets to 409 and tighten replay provenance ([317f0c9](https://github.com/dcc-mcp/cuemesh/commit/317f0c94997db32b4d1b898febd65d2d0796bff8))
* **runtime:** preserve goal and fingerprint checks on idempotent replay ([5be0ee2](https://github.com/dcc-mcp/cuemesh/commit/5be0ee2708d50232028098120eba9e8fbe274bca))
* **runtime:** resolve idempotency receipts before live DCC skill checks ([e85ffbc](https://github.com/dcc-mcp/cuemesh/commit/e85ffbc47ad1696420e2cd7a3940203f0ba03996))
* **runtime:** restore goal replay and provenance on receipt fallback ([e32cc36](https://github.com/dcc-mcp/cuemesh/commit/e32cc3608952b9ccda4d1f7b651a0412bb0475ca))
* **server:** exclude marked read-only voice planning from autonomy inference ([327968a](https://github.com/dcc-mcp/cuemesh/commit/327968af6de8fd62c5e6f59059fa2a27784d197a))
* **server:** exclude read-only voice planning from autonomous task inference ([914c671](https://github.com/dcc-mcp/cuemesh/commit/914c6711736134f8924efa2e64befcd91ddc57bd))
* **server:** finalize open command receipts on execution errors and sanitize metadata ([5c5027a](https://github.com/dcc-mcp/cuemesh/commit/5c5027a1f74c1e6e1b9be8817659f829aed8bce7))
* **server:** harden command receipt pagination, timeouts, ordering, and formatting ([a774d6f](https://github.com/dcc-mcp/cuemesh/commit/a774d6fd57c53fba791f9ce25a198b9e9e66cc55))
* **server:** pass sanitized context into encode_turn ([5cca44e](https://github.com/dcc-mcp/cuemesh/commit/5cca44e1e0d792529dc50f7a7fafa233ff37c814))
* **server:** resolve PR review findings on command receipts and secret redaction ([7b3e3d4](https://github.com/dcc-mcp/cuemesh/commit/7b3e3d4fdb1a1225077fb3e6fd989ef63548c8ed))
* verify DCC skill state on the selected live instance ([b045a0f](https://github.com/dcc-mcp/cuemesh/commit/b045a0f7b375b9b7b7822c80c59e0b3366cd63a9))
* verify DCC skill state on the selected live instance ([35f3019](https://github.com/dcc-mcp/cuemesh/commit/35f301945f81022eae2855dd0533e1008a2b9927))
* **voice:** propagate caller principal into server transcript pump ([ecb88bc](https://github.com/dcc-mcp/cuemesh/commit/ecb88bcf1a7f9b1ea3947ca2bb130ee1306dfca1))
* **voice:** record owner actor on barge-in approval cancellation ([0647c6b](https://github.com/dcc-mcp/cuemesh/commit/0647c6bbe971db8133730391a8792dad95e3c47d))

## [0.17.0](https://github.com/dcc-mcp/cuemesh/compare/v0.16.0...v0.17.0) (2026-12-25)


### Features

* **runtime:** support pi coding agent over native RPC ([bb23287](https://github.com/dcc-mcp/cuemesh/commit/bb232876b6b577c37bc0c6eafce733af3472e8fe))


### Bug Fixes

* **runtime:** address pi RPC admission, fencing, framing, and approval review findings ([dae67f9](https://github.com/dcc-mcp/cuemesh/commit/dae67f91f40f2fd896ac32b03f9d35a38589141e))

## [0.16.0](https://github.com/dcc-mcp/cuemesh/compare/v0.15.0...v0.16.0) (2026-12-25)


### Features

* **runtime:** use activity-aware idle and absolute timeouts for ACP and Claude CLI turns ([3a2d617](https://github.com/dcc-mcp/cuemesh/commit/3a2d6172c9eff78f7425cd0e7de779f1bf7b9a58))
* **runtime:** use activity-aware idle and absolute timeouts for ACP and Claude CLI turns ([33f86a1](https://github.com/dcc-mcp/cuemesh/commit/33f86a1f891f8e1e11105d9a19610fbac05b0a1f))
* **scheduler:** add optional per-runtime concurrency limits ([1dcc6bc](https://github.com/dcc-mcp/cuemesh/commit/1dcc6bce1e01eafca29e7104b1d9feadf20e044f))
* **scheduler:** add optional per-runtime concurrency limits ([de106aa](https://github.com/dcc-mcp/cuemesh/commit/de106aaace88268166e2f7f7806c2933831a3ebe)), closes [#185](https://github.com/dcc-mcp/cuemesh/issues/185)
* **scheduler:** hold queued runs while runtime quota is exhausted ([2279681](https://github.com/dcc-mcp/cuemesh/commit/2279681e24eaadee8110e1e8c73bde3303f7395a))
* **scheduler:** hold queued runs while runtime quota is exhausted ([daa6eee](https://github.com/dcc-mcp/cuemesh/commit/daa6eee5deb626f7c6d599b1c3fb78ea1f6aa209))


### Bug Fixes

* **ci:** install rustfmt and normalize PostgreSQL scratch cleanup ([722829f](https://github.com/dcc-mcp/cuemesh/commit/722829f97255467f0a559389670988d596511ba8))
* **ci:** keep PostgreSQL build progress visible and lighter ([1a26326](https://github.com/dcc-mcp/cuemesh/commit/1a26326b148abe9bae67fad23b9adad723bde710))
* **runtime:** avoid ACP session table lock inversion on timeout and close ([2e7f286](https://github.com/dcc-mcp/cuemesh/commit/2e7f286cbf57684fa1a99905f1cf3904b7dc62fa))
* **runtime:** repair ACP and Claude CLI turn timeout lifecycle and formatting ([a5321bb](https://github.com/dcc-mcp/cuemesh/commit/a5321bbd2eaab6f57530e457316ba3997a64c0e8))
* **scheduler:** evaluate rate-limit holds before claim and guard updates ([18bf48d](https://github.com/dcc-mcp/cuemesh/commit/18bf48daea16681c42b12d38b80fe147cddde27e))
* **scheduler:** resolve runtime capacity claim, isolation, Postgres, and reload bugs ([82e4065](https://github.com/dcc-mcp/cuemesh/commit/82e40653b80344c1261c06a0ad9dcb247f461b84))
* **server:** bound ACP cancel write and terminate process before recording timeout ([74669b6](https://github.com/dcc-mcp/cuemesh/commit/74669b63cb2e08534e7d8f7e2854063936909419))
* **test:** select one cargo executable in PostgreSQL harness ([f299d12](https://github.com/dcc-mcp/cuemesh/commit/f299d129fef4503b435275cf9df066edf7f38c07))

## [0.15.0](https://github.com/dcc-mcp/cuemesh/compare/v0.14.1...v0.15.0) (2026-12-24)


### Features

* **runtime:** reclaim delivered task-owned Git worktrees ([0dc36f2](https://github.com/dcc-mcp/cuemesh/commit/0dc36f244c653fd728148e4366bdf0ff03c4b164))
* **runtime:** reclaim delivered task-owned Git worktrees ([9ce78ca](https://github.com/dcc-mcp/cuemesh/commit/9ce78ca00c43f357d201869418d6a2ed1f5456eb))
* **scheduler:** allow explicit IANA timezone on agent prompt schedules ([#167](https://github.com/dcc-mcp/cuemesh/issues/167)) ([4175957](https://github.com/dcc-mcp/cuemesh/commit/4175957c362446abfa3b2b04eb0d92e1cd01d9c6))


### Bug Fixes

* add version-aware daemon takeover ([be1ebee](https://github.com/dcc-mcp/cuemesh/commit/be1ebeeee0310adf9c3a44bb36fc7d38ec21eab1))
* add version-aware daemon takeover ([7e01b9f](https://github.com/dcc-mcp/cuemesh/commit/7e01b9fe5513a2a884d65f9da6aafcbb8fd365b3))
* bound daemon cleanup and compare resolved launch paths ([5df4f39](https://github.com/dcc-mcp/cuemesh/commit/5df4f3953d99378cd2fef2dc3a50889fa1bc8305))
* **e2e:** rewrite prerelease versions in copied lockfile ([25b989e](https://github.com/dcc-mcp/cuemesh/commit/25b989e98a6950b513d2162a00e5fdfacece680d))
* **live-call:** classify unsupported Codex before numeric auth checks ([fd3a3ee](https://github.com/dcc-mcp/cuemesh/commit/fd3a3ee3121f7aba6e696f540ba7f0beeccfeeaf))
* **live-call:** reject stale Codex CLI and enable realtime thread feature ([431abf7](https://github.com/dcc-mcp/cuemesh/commit/431abf722e50865c61b1c893d1b139a5ac7e8693))
* **runtime:** close fail-open worktree reclaim and delivery proof gaps ([5c024ec](https://github.com/dcc-mcp/cuemesh/commit/5c024ec5f7979147458ffbbb497982b2d3379294))
* **runtime:** fail closed on worktree ownership and artifact containment ([9d4b777](https://github.com/dcc-mcp/cuemesh/commit/9d4b777d0d8a936f992957cc0b7f6a32826854b4))
* **runtime:** harden worktree registration, ownership checks and report scanning ([46b30de](https://github.com/dcc-mcp/cuemesh/commit/46b30de68e4c8f205c2dfe85fe76fc58d4c5f1d4))
* verify daemon ownership and drain active runs before takeover ([8e9d538](https://github.com/dcc-mcp/cuemesh/commit/8e9d538642fe13b4b25a5da8a8882b56ded29461))

## [0.14.1](https://github.com/dcc-mcp/cuemesh/compare/v0.14.0...v0.14.1) (2026-12-21)


### Bug Fixes

* **plugins:** derive effective capability from live surfaces ([6f9947c](https://github.com/dcc-mcp/cuemesh/commit/6f9947cf4e26b8ed594e0bb155804fc59b7d2552))

## [0.14.0](https://github.com/dcc-mcp/cuemesh/compare/v0.13.0...v0.14.0) (2026-12-20)


### Features

* add opt-in batch speech providers and audio routes ([a828925](https://github.com/dcc-mcp/cuemesh/commit/a8289251463112ec504b0495f5fb2849ef98fde9))
* add opt-in batch speech providers and audio routes ([fb08913](https://github.com/dcc-mcp/cuemesh/commit/fb0891383a5c83b58cffb9c3b56c20d38c354186))
* add pinned service reads to the Python SDK ([987c0b6](https://github.com/dcc-mcp/cuemesh/commit/987c0b663d514d947b3f8ab9ed15ba3444aef4e5))
* bind dictated DCC requests and corrections to verified runs ([c69b615](https://github.com/dcc-mcp/cuemesh/commit/c69b615c5b159a494de1fa6a40c5258b963fde1e))
* bind live calls and pending approvals to the selected DCC process ([4e284fc](https://github.com/dcc-mcp/cuemesh/commit/4e284fce2f77eff8776b63f6b9389d7521668763))
* bind live calls and pending approvals to the selected DCC process ([4fa7716](https://github.com/dcc-mcp/cuemesh/commit/4fa7716712069febf83831ddef333d86c8c577aa))
* pin and verify artifact reports in the Python SDK ([6337b9d](https://github.com/dcc-mcp/cuemesh/commit/6337b9d194bb259e769484417366f4978726d403))
* pin and verify artifact reports in the Python SDK ([a215f70](https://github.com/dcc-mcp/cuemesh/commit/a215f7036014724d5c6b196dec2eb3d4fbf2ea9a))


### Bug Fixes

* admit channel prompts with their session binding and skip redeliveries ([a733c30](https://github.com/dcc-mcp/cuemesh/commit/a733c3051ec9def4654348319cacad62beaba4b3))
* align voice approval options and keep gateway checks outside call locks ([e38d00d](https://github.com/dcc-mcp/cuemesh/commit/e38d00d644dc0dac88b5c5b2c735cf18355f25a4))
* close isolated live calls on revoke ([03b3ed4](https://github.com/dcc-mcp/cuemesh/commit/03b3ed461e523815b974f7901ef3044964ea8fd3))
* commit channel inbox markers with their queued tasks ([0373eb2](https://github.com/dcc-mcp/cuemesh/commit/0373eb2df1140fab7f619716c921e147f3e232c9))
* defer and revalidate personal DCC reminders ([a274561](https://github.com/dcc-mcp/cuemesh/commit/a274561e8758818ec4ab9c3024dcac89ae211f65))
* defer and revalidate personal DCC reminders ([7d8c8d3](https://github.com/dcc-mcp/cuemesh/commit/7d8c8d334ad6a0294133c934e3f31fd0cc76a7b3))
* isolate live calls and add interrupt contract ([d2fde07](https://github.com/dcc-mcp/cuemesh/commit/d2fde078a4f5b29d4eefc6b793f05ee84f043f15))
* isolate live calls and add interrupt contract ([3c08ae1](https://github.com/dcc-mcp/cuemesh/commit/3c08ae17671097b4e8f4885e8d1866a220bda158))
* isolate WeChat queues and WeCom replies by account ([eef5ea6](https://github.com/dcc-mcp/cuemesh/commit/eef5ea69101f2e2d1d888b814d58ccb418afd559))
* isolate WeChat queues and WeCom replies by account ([93ea27d](https://github.com/dcc-mcp/cuemesh/commit/93ea27d5df3925b6774158b1fa850cba3c9d3dc7))
* isolate WeCom connections by account ([97504ca](https://github.com/dcc-mcp/cuemesh/commit/97504ca1a61bb82477dacc17699b5a4286b54609))
* **issues:** preserve external search terms ([55732ae](https://github.com/dcc-mcp/cuemesh/commit/55732aec4c0c2c7970095c7a72bbd1c157f2fbc8))
* **issues:** preserve retention ordering ([34b7d3f](https://github.com/dcc-mcp/cuemesh/commit/34b7d3f53a159de358c8afafbfb3b6a75dee67a9))
* keep channel admission alive across reconnects ([e593625](https://github.com/dcc-mcp/cuemesh/commit/e593625c8dc30db349cdb09bc91b170517c15d4f))
* keep managed workers running when a personal dispatcher stops ([c982dbb](https://github.com/dcc-mcp/cuemesh/commit/c982dbb818ddab6f2a2c21dcb9e4434dfea54b30))
* keep managed workers running when a personal dispatcher stops ([dc36ca1](https://github.com/dcc-mcp/cuemesh/commit/dc36ca14e0c6f052b724bf45db81463950509337))
* keep manifest WeCom connectors account-owned ([c015674](https://github.com/dcc-mcp/cuemesh/commit/c015674df0650f0489abb4204e3e1beb80021eb4))
* keep voice decisions bound to the correct option and call ([ee313b9](https://github.com/dcc-mcp/cuemesh/commit/ee313b926f190a68b097a2a879e7a7dd7194266f))
* make service database upgrades atomic and version-aware ([89c1630](https://github.com/dcc-mcp/cuemesh/commit/89c16303c50781805a555b9474d826b126bf4c9e))
* make service database upgrades atomic and version-aware ([0a3f775](https://github.com/dcc-mcp/cuemesh/commit/0a3f775236eb411f931e8d53e8db60b411da7530))
* preserve live replies during interrupt races ([0080f9b](https://github.com/dcc-mcp/cuemesh/commit/0080f9bfc58df5317b123ea1d06ebb0c6df5bb3d))
* preserve pairing state and installations across concurrent failures ([3c482cb](https://github.com/dcc-mcp/cuemesh/commit/3c482cb66b98655599dee593e97b5f4b7f528e89))
* preserve SQLite feature migrations after schema upgrades ([1d71f49](https://github.com/dcc-mcp/cuemesh/commit/1d71f49b93b27420187b501db2f89c8f9911759b))
* prevent automatic check-ins from changing personal memory ([b036dba](https://github.com/dcc-mcp/cuemesh/commit/b036dba05eb5031eaaaff3aa0025b1fd18ceb6f0))
* publish service readiness after database checks ([eae785a](https://github.com/dcc-mcp/cuemesh/commit/eae785a00a46a443bbbddb28dfeaefcf09bb3fcc))
* reject stale and conflicting WeChat and WeCom pairing receipts ([eb839f6](https://github.com/dcc-mcp/cuemesh/commit/eb839f691858f8fd5477075875943d4d1da98d9e))
* reject stale and conflicting WeChat and WeCom pairing receipts ([009fdd3](https://github.com/dcc-mcp/cuemesh/commit/009fdd32fef741e90f09db3907f0e71ed8c70272))
* reserve dispatcher lane names for coordination runs ([573a78d](https://github.com/dcc-mcp/cuemesh/commit/573a78d8d1817e53fb5746e5f6ab2ceb4f0c699f))
* retain and verify the selected DCC process for queued turns ([9bcce48](https://github.com/dcc-mcp/cuemesh/commit/9bcce48dccdab99abd93e042e4f9e312ead8f74f))
* retain and verify the selected DCC process for queued turns ([#145](https://github.com/dcc-mcp/cuemesh/issues/145)) ([f205a86](https://github.com/dcc-mcp/cuemesh/commit/f205a8655946cb3e12c9443d3a45faf7bda934a8))
* return the original subagent run on assignment replay ([b542706](https://github.com/dcc-mcp/cuemesh/commit/b542706b1f0add4a2a8e917ca358732f3efebcd6))
* return the original subagent run on assignment replay ([da4816d](https://github.com/dcc-mcp/cuemesh/commit/da4816d48a637e36757973b1f0a0e9746ea20142))
* revoke pending WeChat and WeCom replies when connections close ([d061f4e](https://github.com/dcc-mcp/cuemesh/commit/d061f4e1ba03aa19e0bf1496d92e583afda46668))
* revoke pending WeChat and WeCom replies when connections close ([d061f4e](https://github.com/dcc-mcp/cuemesh/commit/d061f4e1ba03aa19e0bf1496d92e583afda46668))
* revoke pending WeChat and WeCom replies when connections close ([8e22d41](https://github.com/dcc-mcp/cuemesh/commit/8e22d41800f2acd6f2f296a9a8813b552d32bc13))
* scope WeCom connections by owning account ([a06b666](https://github.com/dcc-mcp/cuemesh/commit/a06b6660f7289aecef87a7011077168a7f4c6f7d))
* stop denied WeChat deliveries and validate reply receipts ([ba19578](https://github.com/dcc-mcp/cuemesh/commit/ba1957871bac801d5b02d8568a2e1b230601b9bc))
* stop denied WeChat deliveries and validate reply receipts ([4dea03c](https://github.com/dcc-mcp/cuemesh/commit/4dea03cddf152a80f9db730d20b0d993dcc5971e))


### Performance Improvements

* **issues:** index records and scope detail hydration ([1732661](https://github.com/dcc-mcp/cuemesh/commit/17326614b451feedeed8e1a981ee410a6746274c))

## [0.13.0](https://github.com/dcc-mcp/cuemesh/compare/v0.12.0...v0.13.0) (2026-12-19)


### Features

* accept follow-ups without cancellation and report delegated results ([88a88b2](https://github.com/dcc-mcp/cuemesh/commit/88a88b2b8702eb156aae963803aa296d7a9c5f5b))
* bridge verified managed delegations to the desktop companion ([d3cf098](https://github.com/dcc-mcp/cuemesh/commit/d3cf0988a470c269bc1be2543dbfdd26767675e7))
* expose binding-scoped usage to desktop apps ([fce055e](https://github.com/dcc-mcp/cuemesh/commit/fce055e08c9a4bd3cc49085757372a3f98a5053a))
* harden gateway isolation and package Windows preview ([ada889c](https://github.com/dcc-mcp/cuemesh/commit/ada889c0e5a0d3624a2038720e70d8f1a856b326))
* integrate scoped service gateway and agent clients ([df0f3db](https://github.com/dcc-mcp/cuemesh/commit/df0f3dbe35fa6ac1db4e95c0b4f9d225d3be3e74))
* integrate scoped service gateway and desktop extension clients ([#124](https://github.com/dcc-mcp/cuemesh/issues/124)) ([1e99df3](https://github.com/dcc-mcp/cuemesh/commit/1e99df3681deaca7636c6f8b28624764f5de1975))
* preserve running work and return delegated results to the parent ([ff894b8](https://github.com/dcc-mcp/cuemesh/commit/ff894b895ec933402aad35d0cb7c16bfed0bd8c1))


### Bug Fixes

* anchor companion events to the owning workbench ([cf1f432](https://github.com/dcc-mcp/cuemesh/commit/cf1f432386647f130b8e648d18fb8a760c5c2f68))
* keep idle dispatch queues independent of session table locks ([509b68b](https://github.com/dcc-mcp/cuemesh/commit/509b68b0ae8f30b91c159c4f9c0076abe80377db))
* reserve gateway metering capacity before dispatch ([074eaf3](https://github.com/dcc-mcp/cuemesh/commit/074eaf3b728d46d97152ae5af37c8fca6b4094ae))
* skip empty steering queue scans ([453c51b](https://github.com/dcc-mcp/cuemesh/commit/453c51b5ecd77869e35eb9b53b2199ac4decae0e))
* verify runtime receipts and preserve queued handoff results ([81e7d2e](https://github.com/dcc-mcp/cuemesh/commit/81e7d2e63c8d2cbf7ceca3673692bf1861d68be3))

## [0.12.0](https://github.com/dcc-mcp/cuemesh/compare/v0.11.1...v0.12.0) (2026-12-18)


### Features

* **personal:** WeCom official QR + hot WS, native WeChat iLink, and unified GitHub auth & PR sync ([546d92c](https://github.com/dcc-mcp/cuemesh/commit/546d92c211c71bbd7596037c6ae9869e1f92f719))
* **personal:** WeCom official QR + hot WS, native WeChat iLink, and unified GitHub auth & PR sync ([71c889f](https://github.com/dcc-mcp/cuemesh/commit/71c889f02ba7b89ed263c9a9f10063f1433e7218))


### Bug Fixes

* **personal:** address remaining PR review findings on manifest nonce, IPv6 loopback and PR cache ([2205b49](https://github.com/dcc-mcp/cuemesh/commit/2205b4930184d81bac476d861974bf6d8b13dc5f))
* **personal:** harden channel and GitHub integration review findings ([86eee73](https://github.com/dcc-mcp/cuemesh/commit/86eee7376ea685e24e3ee8ec391fb1cbb70a91a6))
* **personal:** harden GitHub refresh, WeChat pairing, and WeCom lifecycle review findings ([1365826](https://github.com/dcc-mcp/cuemesh/commit/13658260f0286a4846d26a541e1faf514f005e2a))
* **personal:** resolve GitHub refresh race and WeChat PIN deadlock ([acd21a0](https://github.com/dcc-mcp/cuemesh/commit/acd21a0e8bf97fafb4d010bd43ced5ce21b6c1b5))

## [0.11.1](https://github.com/dcc-mcp/cuemesh/compare/v0.11.0...v0.11.1) (2026-12-17)


### Bug Fixes

* **model-api:** address review findings on non-reasoning fast path ([896679b](https://github.com/dcc-mcp/cuemesh/commit/896679b802f16661e6a791ae0ea0ccdc4fc97016))


### Performance Improvements

* **model-api:** add non-reasoning fast path for auxiliary turns ([b8742fa](https://github.com/dcc-mcp/cuemesh/commit/b8742fa6afa94634b99436cc2d57cbff8ef108d7))
* **model-api:** non-reasoning fast path for auxiliary turns ([cae28c5](https://github.com/dcc-mcp/cuemesh/commit/cae28c5124772cae27efee6ae3d6fe7893563ecf))
* **persist:** materialize inbox unread and approval counters ([01f1f21](https://github.com/dcc-mcp/cuemesh/commit/01f1f21be87613d91957333135dddb8fe8811ddb))
* **persist:** materialize inbox unread and approval counters ([289d673](https://github.com/dcc-mcp/cuemesh/commit/289d67372ba44b9d1d0491a2cdbd87e81da50d99))

## [0.11.0](https://github.com/dcc-mcp/cuemesh/compare/v0.10.0...v0.11.0) (2026-12-16)


### Features

* **server:** add ExternalSessionProvider federation standard, 8 providers, REST/MCP APIs, and Codex resume ([#106](https://github.com/dcc-mcp/cuemesh/issues/106)) ([ae6b0b9](https://github.com/dcc-mcp/cuemesh/commit/ae6b0b96e3508a291f3529e7ec7cca4d7f30e552))
* **super-agent:** unified Issue/Task spine (Jira v3), custom runtimes, subagents, Deliverable Library, voice modality & lean super-agent MCP ([#107](https://github.com/dcc-mcp/cuemesh/issues/107)) ([e491fd3](https://github.com/dcc-mcp/cuemesh/commit/e491fd308a31717f3f9e087645e253b777a03925))

## [0.10.0](https://github.com/dcc-mcp/cuemesh/compare/v0.9.0...v0.10.0) (2026-12-15)


### Features

* add durable super agent orchestration and MCP skills ([#99](https://github.com/dcc-mcp/cuemesh/issues/99)) ([ad81ae8](https://github.com/dcc-mcp/cuemesh/commit/ad81ae8f493d5eebd187118bf3fd8bfacac7b5d7))
* add layered harness profiles and scoped audit access ([#98](https://github.com/dcc-mcp/cuemesh/issues/98)) ([e15e7ff](https://github.com/dcc-mcp/cuemesh/commit/e15e7ff0e17bfe98269a9a02cc33ba5c979ec342))
* add reviewed execution strategies and evolution workflows ([#97](https://github.com/dcc-mcp/cuemesh/issues/97)) ([29b4088](https://github.com/dcc-mcp/cuemesh/commit/29b408831d7c7d44cc035d2a18d0212d54bf7902))
* **evolution:** add complete Gear evolution suite (diagnosis, strategies, RRSI, OPRO, DarwinX, curriculum) ([971e046](https://github.com/dcc-mcp/cuemesh/commit/971e046c95464601465e80ac988e1b0fb8cfec3f))
* **harness:** add DSH layered profiles, HarnessKernel, and declarative DCC capability profiles ([361febe](https://github.com/dcc-mcp/cuemesh/commit/361febe4d0cbfa068a70d4d63a4ee1e16269c206))
* integrate WorkBuddy Code, Grok Bot, OpenMausBot and DSH ([f470d62](https://github.com/dcc-mcp/cuemesh/commit/f470d62be23e0fe09a6d192e887bd8142ff1a374))
* integrate WorkBuddy Code, Grok Bot, OpenMausBot and DSH ([#103](https://github.com/dcc-mcp/cuemesh/issues/103)) ([a8c8648](https://github.com/dcc-mcp/cuemesh/commit/a8c8648431e0cfcb01110028262fa7bc84da8ed0))
* **super-agent:** add cuemesh_dcc and cuemesh_surface ecosystem meta-tools, PolicyGuard approval gate, and superagent profile tool groups ([8085a87](https://github.com/dcc-mcp/cuemesh/commit/8085a87b1847cf0ab68c5a788c9c2a2055096274))
* **super-agent:** unify SEP-2640 skills over MCP, SuperRun orchestration, Gear evolution loop, and A2A auto-route ([61ed321](https://github.com/dcc-mcp/cuemesh/commit/61ed321b1c9a3c44f578ac644aecd2e8bdfa2346))


### Bug Fixes

* admit super runs atomically and reconcile terminal outcomes ([a75278f](https://github.com/dcc-mcp/cuemesh/commit/a75278f2e1bf1ec7629479d369b3d945f89a39ed))
* deduplicate failures within each curriculum batch ([03a0b6d](https://github.com/dcc-mcp/cuemesh/commit/03a0b6d6c53a2af0f81a25e52d7360a0fe759c99))
* distinguish confirmed provider failures from uncertain dispatches ([0a98bb9](https://github.com/dcc-mcp/cuemesh/commit/0a98bb943c8cc19fb6ebe9994d2c900ff09a7f26))
* **evolution:** address review findings across Gear evolution suite ([e1d748c](https://github.com/dcc-mcp/cuemesh/commit/e1d748cc744142628141b237ce8baa1d1330092b))
* **evolution:** harden replay eviction and evidence upgrade validation ([484a805](https://github.com/dcc-mcp/cuemesh/commit/484a8052d058045749905ed9482a9eeb5ff5fb87))
* **evolution:** merge diagnosis edits per trigger and bound rule ID hash suffix to 48 bytes ([c610d19](https://github.com/dcc-mcp/cuemesh/commit/c610d1990b70068cfd81468cf9f612e52e73952b))
* **evolution:** resolve data-integrity review findings across evolution suite ([93d9088](https://github.com/dcc-mcp/cuemesh/commit/93d90889ad52632edfa1a29b902843d7e2da8d27))
* **harness:** add cloud zero-DCC/zero-Magpie profile bundle and strictly gate DCC profiles ([0d7741a](https://github.com/dcc-mcp/cuemesh/commit/0d7741ac58921881fe14eac78e2a5a35d013081f))
* **hotspots:** normalize UTC timestamp parsing, sort/dedup desktop surface hotspots before truncation, and unify cuemesh_feed hot_topics ([b796cda](https://github.com/dcc-mcp/cuemesh/commit/b796cdaeefc147d7685fac63652e4873b43bfa56))
* isolate account secret bindings and runtime fixtures ([59127cc](https://github.com/dcc-mcp/cuemesh/commit/59127ccf5e264635801d6f7805ffb91c284cbfcd))
* isolate desktop sessions and enforce MCP tool profiles ([a270239](https://github.com/dcc-mcp/cuemesh/commit/a270239e19448659d040012f1711dc452bb8a3d7))
* preserve curriculum replay state and late success evidence ([bf6bb9e](https://github.com/dcc-mcp/cuemesh/commit/bf6bb9e3d59713370690d8d5383f2eafdb7d125a))
* restrict harness mutations and isolate audit and skill configuration ([6aa768d](https://github.com/dcc-mcp/cuemesh/commit/6aa768dcd183b35384a54385354b9481cb4555c6))
* **super-agent:** decouple MCP tool groups, add cuemesh_feed with deterministic hot-topic ordering, hydrate context_refs, and fix mcp --url ([bf08540](https://github.com/dcc-mcp/cuemesh/commit/bf08540e4641745f3e8d0b9e1148d4fd06fb2034))

## [0.9.0](https://github.com/dcc-mcp/cuemesh/compare/v0.8.1...v0.9.0) (2026-12-13)


### Features

* **acp:** support legacy models/modes, dynamic permissions, and blank stdout lines ([#91](https://github.com/dcc-mcp/cuemesh/issues/91)) ([5c358ba](https://github.com/dcc-mcp/cuemesh/commit/5c358baa78163a8caab74c841795a78c25f2ca05))
* add reviewed playbooks for recall and skill suggestions ([0c5d78d](https://github.com/dcc-mcp/cuemesh/commit/0c5d78df82ded64c4c2c9c6472d245ebd533de36))
* add scoped memory search and on-demand local semantic recall ([0326be9](https://github.com/dcc-mcp/cuemesh/commit/0326be9430263a1caf5228bfa2c0e577fbdf2090))
* add typed transport metadata to tool events ([d0ce207](https://github.com/dcc-mcp/cuemesh/commit/d0ce2076fc46bf24cd093f8da5c67568e9fdea7d))
* add typed transport metadata to tool events ([e0e6ae0](https://github.com/dcc-mcp/cuemesh/commit/e0e6ae017cc8521653628ed3e25ab59c66952916))
* evolve recall rules and skill suggestions from verified examples ([656eff6](https://github.com/dcc-mcp/cuemesh/commit/656eff6e16fa35241855417d12a53dba58c71de7))
* expose scoped scene inventories for Houdini Max and Unreal ([3cfe98b](https://github.com/dcc-mcp/cuemesh/commit/3cfe98be7f7e99b26068b1932d93d9e2f16c18fc))
* index scoped context references and expose personal history recall ([4235c21](https://github.com/dcc-mcp/cuemesh/commit/4235c21d9d854d02c08d55e230321bcb896c63c4))
* **model-api:** support Anthropic messages and Google Gemini protocols ([#93](https://github.com/dcc-mcp/cuemesh/issues/93)) ([c11611f](https://github.com/dcc-mcp/cuemesh/commit/c11611f61d912cefbde473d619a59c7b7d8d796e))
* pin mesh dispatch to tenant-scoped service instances ([565c298](https://github.com/dcc-mcp/cuemesh/commit/565c298bbc7e06a46866c37a27fe10e29ab72a09))
* preserve authorized reply images in session history ([ca01a22](https://github.com/dcc-mcp/cuemesh/commit/ca01a22267e807420f2a3772cef5b2ce59a5406c))
* preserve authorized reply images in session history ([fafa84d](https://github.com/dcc-mcp/cuemesh/commit/fafa84df4886de443a846a3642bcbd5ef9afab6e))
* **runtime:** expand built-in ACP runtime discovery, bounded probing, and presets ([#87](https://github.com/dcc-mcp/cuemesh/issues/87)) ([25b33c9](https://github.com/dcc-mcp/cuemesh/commit/25b33c9392aa31ba419b9af74d442b5691fd9675))
* **web-chat:** add manual runtime re-detection and group uninstalled runtimes ([#96](https://github.com/dcc-mcp/cuemesh/issues/96)) ([a08745b](https://github.com/dcc-mcp/cuemesh/commit/a08745bb3cb8128d8bf9b3cde62aad9204cee0ee))


### Bug Fixes

* include the offline encoder in server builds ([10456d8](https://github.com/dcc-mcp/cuemesh/commit/10456d8b3dd4c88ede284171cc4d71660827a8b8))
* match skill prompts containing tool and asset IDs ([5a178ab](https://github.com/dcc-mcp/cuemesh/commit/5a178abfd4060879b66859a91c3cf9fa15092d04))
* match skill prompts that include DCC tool names ([1e97a36](https://github.com/dcc-mcp/cuemesh/commit/1e97a36f1392a9541566fa3bc054abc29cfa9591))
* **server:** mask credentials before replacing markers in stream deltas ([26bc467](https://github.com/dcc-mcp/cuemesh/commit/26bc4675e09f7d5136a567e91844cc5162693147))

## [0.8.1](https://github.com/dcc-mcp/cuemesh/compare/v0.8.0...v0.8.1) (2026-12-11)


### Bug Fixes

* **ci:** bind PyPI trusted publishing to the pypi environment ([2a9458d](https://github.com/dcc-mcp/cuemesh/commit/2a9458df67a132f9d00f678b45cab1ad1c973a11))
* **ci:** bind PyPI trusted publishing to the pypi environment ([599bea1](https://github.com/dcc-mcp/cuemesh/commit/599bea16cdb09ef58572ffdb78c3cb5164971af8))

## [0.8.0](https://github.com/dcc-mcp/cuemesh/compare/v0.7.0...v0.8.0) (2026-12-11)


### Features

* **agents:** expose local runtime availability in agent list ([f36e8bb](https://github.com/dcc-mcp/cuemesh/commit/f36e8bbd13ac9290dc5de5099ce0363ffeaa0163))


### Bug Fixes

* align agent availability consumers with runtime probe fields ([c1c75df](https://github.com/dcc-mcp/cuemesh/commit/c1c75df0e764e072ea92542fe3d0bb84d8d5ae7c))
* **cli:** treat an explicitly empty local manifest directory as an empty workspace ([a1bcf20](https://github.com/dcc-mcp/cuemesh/commit/a1bcf203c26682617d14f72d0b1f455f3f729fc5))
* **cli:** treat explicitly empty local manifest dirs as empty workspace ([b8631ec](https://github.com/dcc-mcp/cuemesh/commit/b8631ec6cd98bba0849d29ccbb97ca7cc8220bf7))
* keep subscription checkpoint writes on the writer connection ([b125abb](https://github.com/dcc-mcp/cuemesh/commit/b125abbb827f38dd19c96ff05e5433d8659fd5e4))
* **manifest:** propagate directory access errors during manifest discovery ([7c0c561](https://github.com/dcc-mcp/cuemesh/commit/7c0c5615f3ce57ced1bf59334f7826862bdc8568))
* separate chat eligibility from runtime availability ([c66d934](https://github.com/dcc-mcp/cuemesh/commit/c66d93430d0023865d58e7ccf9dc204f14a7af64))


### Performance Improvements

* reduce concurrent read latency with a SQLite reader pool ([d5ac2bf](https://github.com/dcc-mcp/cuemesh/commit/d5ac2bf5077fb2b3ad6b47fdbe16f7c30d8f3e21))
* reduce concurrent read latency with a SQLite reader pool ([a288023](https://github.com/dcc-mcp/cuemesh/commit/a2880234a70052f7376f52823f79b41086fbb106))

## [0.7.0](https://github.com/dcc-mcp/cuemesh/compare/v0.6.0...v0.7.0) (2026-12-11)


### Features

* add bidirectional Surface Bridge and agent MCP tools for hotspots, workspace env, and desktop UI control ([#67](https://github.com/dcc-mcp/cuemesh/issues/67)) ([84f01f7](https://github.com/dcc-mcp/cuemesh/commit/84f01f7401d506655b6fdad8f0c39893b2c8d932))
* add cross-session search, context digest, empty-thread cleanup, and agent recall MCP tools ([#65](https://github.com/dcc-mcp/cuemesh/issues/65)) ([2591e00](https://github.com/dcc-mcp/cuemesh/commit/2591e00fd98a8beda3f093b793999c3331e224a0))
* add server-side live voice sessions, permission_mode, and agent model sync ([#61](https://github.com/dcc-mcp/cuemesh/issues/61)) ([0ef2e6a](https://github.com/dcc-mcp/cuemesh/commit/0ef2e6acea6e2d1c2b318de4dcca4870c0b92cb9))
* add session project context, read-only importers, and codex run options ([#62](https://github.com/dcc-mcp/cuemesh/issues/62)) ([12f2faa](https://github.com/dcc-mcp/cuemesh/commit/12f2faade400064bd12b9130661ed489cc4ca771))
* add warm Codex sessions, confirmed provider failure handling, and Start Fresh session reset ([#68](https://github.com/dcc-mcp/cuemesh/issues/68)) ([dd1c0a4](https://github.com/dcc-mcp/cuemesh/commit/dd1c0a4498573adb39dcac542c4f440ccad48769))
* fix live voice task dispatch, add context budget/compaction, and tag voice threads ([#64](https://github.com/dcc-mcp/cuemesh/issues/64)) ([66b46c9](https://github.com/dcc-mcp/cuemesh/commit/66b46c97cb83e54654acbf3959f271b49824f684))
* goals bound a run tree (ADR 0007) ([#53](https://github.com/dcc-mcp/cuemesh/issues/53)) ([a0e528f](https://github.com/dcc-mcp/cuemesh/commit/a0e528f85c757c5e6e80c4fbd3a47a6056e97ef8))
* **live-call:** propagate and hot-swap execution brain model, effort, and permission mode ([#66](https://github.com/dcc-mcp/cuemesh/issues/66)) ([bddd488](https://github.com/dcc-mcp/cuemesh/commit/bddd48813a38a5e1312aeeb49ac7278410137424))
* model-api runtime ([#57](https://github.com/dcc-mcp/cuemesh/issues/57), [#58](https://github.com/dcc-mcp/cuemesh/issues/58)), Grok Bot discovery ([#50](https://github.com/dcc-mcp/cuemesh/issues/50)), and local multi-account isolation (ADR 0008) ([#60](https://github.com/dcc-mcp/cuemesh/issues/60)) ([df4da2d](https://github.com/dcc-mcp/cuemesh/commit/df4da2d7a689ed31a6837e308d64c75d4850861b))
* **personal:** add zero-token script watchers with event-driven agent wake ([894eaab](https://github.com/dcc-mcp/cuemesh/commit/894eaab70921787ce75fa0b492b0ab60c22bbecf))
* **personal:** zero-token script watchers with event-driven agent wake ([7b7bdb8](https://github.com/dcc-mcp/cuemesh/commit/7b7bdb8757c7df8c457a97b6fe221ba79e5db164))
* **plugins:** allow token_env bearer auth on literal loopback HTTP MCP endpoints ([3159e93](https://github.com/dcc-mcp/cuemesh/commit/3159e93ae94e2354aeba476b726b294246782425))
* pure functional turn admission, follow-up coalescing, immutable session provenance, and warm-pool telemetry ([#69](https://github.com/dcc-mcp/cuemesh/issues/69)) ([115c1f3](https://github.com/dcc-mcp/cuemesh/commit/115c1f3702c28bae42f42e1afc8234c200ff82e7))
* real-time voice progress & approval bridge, Codex model/permission passthrough, and separated voice/execution model config ([#70](https://github.com/dcc-mcp/cuemesh/issues/70)) ([d3d63be](https://github.com/dcc-mcp/cuemesh/commit/d3d63beb277e3853b5bc646475fc1316e80e731c))
* **server:** expose per-run cuemesh_automation MCP tools to Codex and Claude turns ([#59](https://github.com/dcc-mcp/cuemesh/issues/59)) ([75798f0](https://github.com/dcc-mcp/cuemesh/commit/75798f0666c9e4f959a7f307e99102cc1ddfcf81))
* **server:** loopback MCP bearer auth, zero-legacy DCC Buddy identity, and session thread CRUD ([8cfa8ab](https://github.com/dcc-mcp/cuemesh/commit/8cfa8ab68367eaac67a8ccaa60d31048260971cb))
* **server:** unify DCC Buddy personal identity sync and mount HTTP MCP for Codex and ACP ([afdf942](https://github.com/dcc-mcp/cuemesh/commit/afdf9428d51d4b2f56eb15f11e0c9dada8ce2e3d))


### Bug Fixes

* **codex:** do not time out a tool call that is silent while it runs ([#54](https://github.com/dcc-mcp/cuemesh/issues/54)) ([3a88e04](https://github.com/dcc-mcp/cuemesh/commit/3a88e040018e3dc791cbb8bc818f06a0b5289773))
* contain live voice processes, tear down background tasks on shutdown, and make proactive heartbeats opt-in ([#71](https://github.com/dcc-mcp/cuemesh/issues/71)) ([2e9bbe2](https://github.com/dcc-mcp/cuemesh/commit/2e9bbe29589e6f02203545a2a9e8e5a2f2e6b704))
* isolate relay requests and converge identical sync edits ([#63](https://github.com/dcc-mcp/cuemesh/issues/63)) ([a90be80](https://github.com/dcc-mcp/cuemesh/commit/a90be8023b087df4df6f580f73a3ea9b64c2e38c))
* **personal:** replace contained old names and restore release markers ([6626ed8](https://github.com/dcc-mcp/cuemesh/commit/6626ed800071fe1e7e7225e5ccf2afe265cbb28b))
* **server:** address review findings on identity sync and loopback MCP config ([c8b8584](https://github.com/dcc-mcp/cuemesh/commit/c8b858475c52d826b984f7bcdb24e5b651c0a547))
* **server:** harden identity cascade locking and archive safety ([21de99a](https://github.com/dcc-mcp/cuemesh/commit/21de99aab940ad310e83534ee93224946c57b3be))
* **server:** harden identity sync and block withheld token_env forwarding ([8b906bf](https://github.com/dcc-mcp/cuemesh/commit/8b906bf00f81e9ec1641f4937366c48664989198))
* **watcher:** address review findings in script watcher implementation ([eb2db98](https://github.com/dcc-mcp/cuemesh/commit/eb2db981a32d69cb491cd8759836e061224714d2))

## [0.6.0](https://github.com/dcc-mcp/cuemesh/compare/v0.5.0...v0.6.0) (2026-12-09)


### Features

* document and enable host-event automation ([#46](https://github.com/dcc-mcp/cuemesh/issues/46)) ([d406251](https://github.com/dcc-mcp/cuemesh/commit/d406251ce80475682530821b3cf6327873eb0ab5))
* durable leader state, subscriptions, terminal cache and hybrid node/hub sync ([#42](https://github.com/dcc-mcp/cuemesh/issues/42)) ([ecd41c6](https://github.com/dcc-mcp/cuemesh/commit/ecd41c6d7435351cfc58a25611d4ce986ec4b0ee))
* enforce the agent skill contract in CI ([#45](https://github.com/dcc-mcp/cuemesh/issues/45)) ([acf09f7](https://github.com/dcc-mcp/cuemesh/commit/acf09f7c4b742d3a431e08db60ba8f8d6878aa43))
* event fan-out and run lineage (ADR 0006) ([#51](https://github.com/dcc-mcp/cuemesh/issues/51)) ([bca2cfc](https://github.com/dcc-mcp/cuemesh/commit/bca2cfc4639fac022e08be98757a4e21eecbbfe6))
* project tool calls and approvals to AG-UI, reserve model gateways ([#44](https://github.com/dcc-mcp/cuemesh/issues/44)) ([0afd845](https://github.com/dcc-mcp/cuemesh/commit/0afd845b7f0528b4f46c53d76e15aa9334552bdf))


### Bug Fixes

* **adapters:** discover DCC tools beyond gateway search result window ([#40](https://github.com/dcc-mcp/cuemesh/issues/40)) ([f95c8c5](https://github.com/dcc-mcp/cuemesh/commit/f95c8c5a5dc387e4803569735a13c880b85fa875))
* harden dispatch, bound runtime turns by silence, complete the A2A surface ([#43](https://github.com/dcc-mcp/cuemesh/issues/43)) ([a726457](https://github.com/dcc-mcp/cuemesh/commit/a726457d8c804a3461af5121e089561bac6bb024))
* sign trigger events the way the ingress verifies them ([#47](https://github.com/dcc-mcp/cuemesh/issues/47)) ([98a623d](https://github.com/dcc-mcp/cuemesh/commit/98a623de573611ad274a82e5377d546c1f734f90))
* **windows:** pass CREATE_NO_WINDOW when spawning contained children and runtime probes ([#49](https://github.com/dcc-mcp/cuemesh/issues/49)) ([39ecd4b](https://github.com/dcc-mcp/cuemesh/commit/39ecd4b2f33d8aab4250b78858fe9c1c4fde9d88))

## [0.5.0](https://github.com/dcc-mcp/cuemesh/compare/v0.4.0...v0.5.0) (2026-12-08)


### Features

* **core:** add ADR 0002 and pluggable mesh, memory, E2EE, and multi-platform seams ([#31](https://github.com/dcc-mcp/cuemesh/issues/31)) ([9377174](https://github.com/dcc-mcp/cuemesh/commit/93771744494ed531e65221ba6e1605600e5af3e1))
* **memory:** add SQLite FTS5 index, closed-loop MCP/HTTP memory tools, and L0 provenance ([#32](https://github.com/dcc-mcp/cuemesh/issues/32)) ([6f8af09](https://github.com/dcc-mcp/cuemesh/commit/6f8af0931b14a427eb8b3235f460fd74b87232a2))
* **mesh:** add multi-tenant Cloud Relay hub, live node registry, and parallel cross-machine dispatch ([#33](https://github.com/dcc-mcp/cuemesh/issues/33)) ([502f472](https://github.com/dcc-mcp/cuemesh/commit/502f4721571759762c724d0b24f0c7e77dd3a824))
* **server:** support embedded desktop hosting, rusqlite 0.39, and loopback CORS ([#35](https://github.com/dcc-mcp/cuemesh/issues/35)) ([02634ac](https://github.com/dcc-mcp/cuemesh/commit/02634acb005dc67006a2e798b9aa341e782e4785))
* **sync:** add watermark-based L2 event log replication over Cloud Relay with auto FTS5 indexing ([#34](https://github.com/dcc-mcp/cuemesh/issues/34)) ([f1fca31](https://github.com/dcc-mcp/cuemesh/commit/f1fca31cdc10f6e2fa7a3352f4e6810981af40ae))

## [0.4.0](https://github.com/dcc-mcp/cuemesh/compare/v0.3.0...v0.4.0) (2026-12-07)


### Features

* **artifacts:** add Magpie-compatible MCP artifact runtime, Gateway review proxy, and mobile QR pairing ([#25](https://github.com/dcc-mcp/cuemesh/issues/25)) ([d8dd50a](https://github.com/dcc-mcp/cuemesh/commit/d8dd50a4c9119d552bf0e7779bb2d1c8d2672be7))
* **persist:** scope task concurrency by thread lane and add dcc_lock mutex ([#22](https://github.com/dcc-mcp/cuemesh/issues/22)) ([4243869](https://github.com/dcc-mcp/cuemesh/commit/42438694db665a36fbd7bc03f6bd6767e49e3bd1))
* **personal:** add multi-lane Personal Agent autonomy, 5-tier memory, and sovereign federation sync ([#24](https://github.com/dcc-mcp/cuemesh/issues/24)) ([b6270cd](https://github.com/dcc-mcp/cuemesh/commit/b6270cd92320afe77e16032caf53dbbd248a1a6f))
* **relay:** add outbound Cloud Relay reverse WebSocket tunnel for 4G/5G mobile access ([#28](https://github.com/dcc-mcp/cuemesh/issues/28)) ([09aadce](https://github.com/dcc-mcp/cuemesh/commit/09aadce2ca1d4ad13157aafc515b481069f7ec6a))
* **runtime:** inject official dccmcp CLI PATH and discover Claude capability models ([#23](https://github.com/dcc-mcp/cuemesh/issues/23)) ([ba4f229](https://github.com/dcc-mcp/cuemesh/commit/ba4f2296cf83f6aef563bcdb85934bdc509bda95))
* **server:** add Desktop plugin registry, subagents, session fork, and run approvals ([#30](https://github.com/dcc-mcp/cuemesh/issues/30)) ([e2f9d8c](https://github.com/dcc-mcp/cuemesh/commit/e2f9d8c5d43e7883d13129ed7d3284c09a545dfe))


### Bug Fixes

* **persist:** enforce DCC host lock on both backends ([#27](https://github.com/dcc-mcp/cuemesh/issues/27)) ([a86f1a0](https://github.com/dcc-mcp/cuemesh/commit/a86f1a0c15be2de57ed8adfe244b8e5dd46b5a3d))
* **runtime:** preserve PATH order and scope model catalog to picker options ([#26](https://github.com/dcc-mcp/cuemesh/issues/26)) ([3fcc84c](https://github.com/dcc-mcp/cuemesh/commit/3fcc84c1f3fc7fb6f3f6eb44064149d27c0b19bb))

## [0.3.0](https://github.com/dcc-mcp/cuemesh/compare/v0.2.0...v0.3.0) (2026-12-06)


### Features

* add pluggable platform seams and PyPI trusted publishing ([#21](https://github.com/dcc-mcp/cuemesh/issues/21)) ([57a6191](https://github.com/dcc-mcp/cuemesh/commit/57a61917319e432e1dd2658535a5d8aec8c8cb92))
* add pooled PostgreSQL persistence ([02c6469](https://github.com/dcc-mcp/cuemesh/commit/02c6469f584db24e013a0b23fca4c2aee4fb3eba))
* bundle CueMesh Web Chat and onboarding ([2ce30e7](https://github.com/dcc-mcp/cuemesh/commit/2ce30e70e285bb664ab86780945b575790f0f4fc))
* bundle Web Chat and add pooled PostgreSQL ([048e2d5](https://github.com/dcc-mcp/cuemesh/commit/048e2d5312c9211e13e7a2d13997022909d356ad))
* bundle Web Chat and add pooled PostgreSQL ([048e2d5](https://github.com/dcc-mcp/cuemesh/commit/048e2d5312c9211e13e7a2d13997022909d356ad))
* discover local runtimes and restore ACP options ([#12](https://github.com/dcc-mcp/cuemesh/issues/12)) ([243292a](https://github.com/dcc-mcp/cuemesh/commit/243292a6d337eb3eed202fd5125bb466be5bd776))
* harden CueMesh for DCC-MCP Desktop integration ([7d388df](https://github.com/dcc-mcp/cuemesh/commit/7d388dfd0a379207987cc5fedaf31effa6df25b6))


### Bug Fixes

* accept provider-normalized default effort when restoring ACP options ([#18](https://github.com/dcc-mcp/cuemesh/issues/18)) ([ad09fdb](https://github.com/dcc-mcp/cuemesh/commit/ad09fdbd1250485ae54bcfc9add7d677acabf577))
* preserve locked package release version markers ([2798630](https://github.com/dcc-mcp/cuemesh/commit/279863042a8cedc04bc7f73b05b2b05b8bd480f3))
* reject results from superseded task leases ([#13](https://github.com/dcc-mcp/cuemesh/issues/13)) ([32fc14a](https://github.com/dcc-mcp/cuemesh/commit/32fc14a70a7e1483af56c08eb2a1719607716950))
* remove build-machine paths from distribution binaries ([#16](https://github.com/dcc-mcp/cuemesh/issues/16)) ([c4427af](https://github.com/dcc-mcp/cuemesh/commit/c4427af44315c81ac365b0fb49e9f0b020078396))
* return existing execution for concurrent plan approval ([d71c84b](https://github.com/dcc-mcp/cuemesh/commit/d71c84bf2e3b0b8bff12e12a649439ee5a1a323e))
* statically link the Windows distribution runtime ([#17](https://github.com/dcc-mcp/cuemesh/issues/17)) ([900c8e1](https://github.com/dcc-mcp/cuemesh/commit/900c8e1c38dbd8f77b97537c034a722949f341d4))

## [0.2.0](https://github.com/dcc-mcp/cuemesh/compare/v0.1.0...v0.2.0) (2026-11-30)


### Features

* **ci:** build and distribute CueMesh CLI and container ([57aeef6](https://github.com/dcc-mcp/cuemesh/commit/57aeef67b4b4f61a6b265af1fa3c72b77c81df66))
* integrate cross-platform brand assets ([1e2c483](https://github.com/dcc-mcp/cuemesh/commit/1e2c483ea445cf8355733f51c4185026ff6a90c5))


### Bug Fixes

* allow manual release dispatch ([cc89b04](https://github.com/dcc-mcp/cuemesh/commit/cc89b04152f83a05f7ed0ade377f84917c74793d))
* fall back to workflow token for releases ([30dc142](https://github.com/dcc-mcp/cuemesh/commit/30dc142f550aad381c449e7abacffcf3a920d397))
* pin portable Python and upgrade CI vx ([9e5d932](https://github.com/dcc-mcp/cuemesh/commit/9e5d93277cbdc2f910472490ca8298aea3e89b9a))
* trigger main branch CI after merges ([1087252](https://github.com/dcc-mcp/cuemesh/commit/108725227b958886fd8d9485e8a6a4adb76921b1))
