# CueMesh developer site

VitePress builds a static project site at `/cuemesh/`. It uses no runtime service, accounts, external search API, analytics, CDN or live configuration. The operator-facing notes in this README are excluded from the site.

## Deployment

The [live developer guide](https://dcc-mcp.github.io/cuemesh/) is served from
the root of the separate `gh-pages` branch. Only reviewed build output belongs
there. Future updates should start from its current remote tip, compare the
staged tree with the verified production output and use a fast-forward push.
Keep source changes in the development branch. Preserve the existing source,
domain and repository settings. The initial setup notes below record the checks
made before the site existed.

## Initial Pages investigation (read only, 2026-12-19)

Checked with local Git and authenticated `gh`. Remote `https://github.com/dcc-mcp/cuemesh.git`, default branch `main`, starting commit `6035180c271fc929027c003b36e12c269b118474`. The CLI reported `loonghao` and repository permissions including `admin` and `push`. The repo is public. Actions were enabled with all actions allowed. The API reported `has_pages: false` and `GET repos/dcc-mcp/cuemesh/pages` returned 404. No Pages branch, main-tree CNAME, Pages workflow or github-pages deployment environment was observed. The organization site reported `https://dcc-mcp.github.io/` and a null custom domain. Its HEAD tree had no `cuemesh` path or CNAME. No settings, branches, domains or deployments were changed. Admin permission alone does not verify that a Pages write or organization approval will succeed.

Recheck immediately before enabling Pages. Read the full results in a trusted terminal and stop on changes, API access errors, an existing site or a path conflict.

```sh
gh api user --jq .login
gh api repos/dcc-mcp/cuemesh --jq '{visibility,default_branch,permissions,has_pages}'
gh api repos/dcc-mcp/cuemesh/pages
gh api repos/dcc-mcp/cuemesh/actions/permissions
gh api repos/dcc-mcp/cuemesh/environments --jq '[.environments[].name]'
gh api repos/dcc-mcp/cuemesh/branches --paginate --jq '.[].name'
gh api 'repos/dcc-mcp/cuemesh/git/trees/main?recursive=1' --jq '[.tree[].path | select(test("CNAME|pages.yml"))]'
gh api repos/dcc-mcp/dcc-mcp.github.io/pages --jq '{html_url,cname}'
gh api 'repos/dcc-mcp/dcc-mcp.github.io/git/trees/HEAD?recursive=1' --jq '{truncated,conflicts:[.tree[].path | select(startswith("cuemesh") or .=="CNAME")]}'
```

## Build and preview

Run inside `developer-site/` with the repository Node version 22.22.3. The direct vx commands below work even if npm lifecycle scripts cannot locate Node on Windows.

```sh
vx npm ci --ignore-scripts --no-audit --no-fund
vx node scripts/build.mjs
vx node scripts/preview.mjs
```

Open `http://127.0.0.1:4187/cuemesh/`. In another shell run `vx node scripts/check-preview.mjs` from this directory to compare the served bytes with every public file. Stop the foreground preview with Ctrl+C. If Node and npm are on PATH, the equivalents are `npm ci --ignore-scripts`, `npm run build` and `npm run preview`.

The production output is `developer-site/.vitepress/dist/`. Rebuild after edits. Only the allowlist in `scripts/catalog.mjs` is staged. The build reads `docs/{service-gateway,model-gateway,memory-providers,super-agent,usage-analytics}.md`, the listed sample files in `examples/{gateway,memory,super-agent}/` and the app route declarations in `crates/cuemesh-server/src/gateway/mod.rs` in this checkout. The Rust source is used only to check OpenAPI paths and methods. The builder checks the examples, JSON Schema, a loopback Node plugin, the local search index, links, anchors and generated inventory. It does not run the Rust service, browser, vendor SDKs or any external integration.

Never point the builder at operator configuration. The generated Markdown, JSON, plain-text example downloads, local search index and other assets are all public. Review all source inputs and generated files before publishing. Automated checks are limited to familiar secret patterns and example placeholders. They cannot rule out sensitive content.

Local verification on 2026-12-19 passed after a clean lockfile install. The build checked 13 guides, 686 links and resource references including search targets, and 12 downloads. Search queries for ShotGrid, plugin and memory found the intended guides. All 75 served files matched the distribution byte for byte. The download and Markdown digest manifest was unchanged on rebuild. Rebuild and rerun the checks after any concurrent edits to inputs. No UI or external deployment was exercised.

## First installation only

1. Recheck all findings above, including the organization tree truncation flag. Require explicit deployment authorization, no existing Pages configuration, no gh-pages ref, no custom domain and no path conflict. Stop on an unexpected result or a protected-branch restriction. Keep the server worktree untouched.
2. After the project tests and site build pass, review **only** the contents of .vitepress/dist/ including Markdown exports, search index, contracts and examples. Confirm the empty .nojekyll marker is present and there is no CNAME, secret, symlink, repository metadata, unpublished internal document, server binary or source map. Verify with a local static server mounted at /cuemesh/.
3. In a new temporary directory outside any existing repository, initialize an empty Git repository with the initial branch gh-pages. Copy only the reviewed dist **contents** including .nojekyll to its root. Inspect every staged path. Set both author and committer locally to loonghao <hal.long@outlook.com>, verify the GitHub hostname and use a short English docs commit. For the authorized publisher only, create the new remote ref with an explicit absent-ref lease using `git push --force-with-lease=refs/heads/gh-pages: origin HEAD:refs/heads/gh-pages`. An existing ref must abort the operation. Never replace an existing branch or update main.
4. Re-read the Pages API after branch creation. If GitHub already enabled Pages, check that the expected branch and root are selected. Otherwise, only while has_pages remains false with a confirmed 404 and administrative access, the authorized publisher can use `gh api --method POST repos/dcc-mcp/cuemesh/pages -f 'source[branch]=gh-pages' -f 'source[path]=/'`. Do not change an existing source, DNS, an environment rule or domain.
5. Inspect `gh api repos/dcc-mcp/cuemesh/pages` and `gh api repos/dcc-mcp/cuemesh/pages/builds/latest`, compare the deployed revision and verify the home page, contracts.html, llms.txt, gateway.openapi.json and a deep link under `https://dcc-mcp.github.io/cuemesh/`. No custom publication workflow is installed.

## Design provenance

`artwork.lock.json` pins the SHA-256 of the reviewed DCC-MCP Artwork Studio 0.2.0-rc.1 inputs and the exact upstream commit. The build verifies the vendored `studio/ui/tokens.css` before adapting its dark selector to VitePress. Recheck upstream bytes at the pinned revision using `gh api repos/dcc-mcp/artwork/contents/PATH?ref=REVISION --jq .content` and base64-decoding before hashing. Update the lock and token source together after review. The site uses system typography, text identification and semantic tokens. No character art, display fonts or third-party site designs are bundled.
