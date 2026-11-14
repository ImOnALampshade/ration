# AUR packaging

Two packages are maintained from this directory:

| Package | Source | Version |
|---|---|---|
| `ration` | release tarball for tag `v$pkgver` | `pkgver` set by hand |
| `ration-git` | `git+https://github.com/ImOnALampshade/ration.git` | `pkgver()` from `git describe --long --tags` → `X.Y.Z.r<N>.g<hash>` (or `r<count>.g<hash>` before the first tag) |

Both build with `cargo build --frozen --release` after `cargo fetch --locked`
(see the [Arch Rust package guidelines](https://wiki.archlinux.org/title/Rust_package_guidelines)),
run `cargo test --frozen` in `check()`, and install:

- `/usr/bin/ration`
- `/usr/lib/systemd/user/ration.{slice,socket,service}`
- `/usr/share/ration/claude-plugin/` (a Claude Code plugin marketplace:
  `.claude-plugin/marketplace.json` plus `plugin/`), which `ration setup`
  registers with Claude Code so the plugin and binary versions always match
- `/usr/share/licenses/ration/LICENSE`, `/usr/share/doc/ration/README.md`

`ration.install` prints the per-user next step after install/upgrade
(`systemctl --user enable --now ration.socket && ration setup`). Packages can't
do this themselves: the socket and the settings belong to each user.

## The AUR repositories

Each AUR package is its own git repository
(`ssh://aur@aur.archlinux.org/ration.git`, `.../ration-git.git`). The files
here are the source of truth; copy them into a clone of the AUR repository on
release. Only the maintainer pushes to the AUR.

## Release loop (`ration`)

1. Bump the version in the workspace `Cargo.toml` and in
   `plugin/.claude-plugin/plugin.json`, commit, and tag: `git tag vX.Y.Z && git push --tags`.
2. In `packaging/aur/ration/PKGBUILD`: set `pkgver=X.Y.Z`, `pkgrel=1`.
3. `updpkgsums` (replaces the `SKIP` placeholder with the tarball's sha256).
4. `makepkg --printsrcinfo > .SRCINFO`
5. `namcap PKGBUILD`, then build in a clean chroot
   (`extra-x86_64-build`, or `makechrootpkg` from `devtools`) and
   `namcap ration-X.Y.Z-1-x86_64.pkg.tar.zst`.
6. Copy `PKGBUILD`, `ration.install` and `.SRCINFO` into the AUR clone, commit
   (`git commit -m "Update to X.Y.Z"`), push.

For a packaging-only fix, bump `pkgrel` instead and skip steps 1 and 3.

## `ration-git`

Its `PKGBUILD` rarely changes. When it does: `makepkg --printsrcinfo > .SRCINFO`,
`namcap`, clean chroot build, copy `PKGBUILD`, `ration.install`, `.SRCINFO`
to the AUR clone, push. The `pkgver` in the file is only a placeholder that
`makepkg` rewrites.

## Checks before every push

```sh
bash -n PKGBUILD ration.install
makepkg --printsrcinfo > .SRCINFO
namcap PKGBUILD
extra-x86_64-build          # clean chroot build + check()
namcap *.pkg.tar.zst
```
