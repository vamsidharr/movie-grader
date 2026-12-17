# Movie Grader

Movie Grader is a native Rust and Slint desktop app that brings movie and TV ratings from multiple sites into one view.

## Features

- Search movies, TV series, mini-series, and people.
- Compare scores from IMDb, Rotten Tomatoes, Metacritic, and Letterboxd.
- Browse IMDb top lists by overall rating, popularity, and selected genres.
- View directors, main cast, character names, and streaming availability.
- Navigate person filmographies and jump to related movies or shows.
- Open cached title and person image galleries with full-size previews.
- Resize the results pane, adjust font size, and use keyboard shortcuts.
- Keep an in-session Back history and bounded response caches.
- Store the optional TMDB credential in the operating system keyring.

## Rating sources

Movie Grader reads public-facing data from the following services:

- IMDb
- Rotten Tomatoes
- Metacritic
- Letterboxd
- TMDB, when a credential is configured

The base movie and TV rating pipeline does not require a TMDB credential. TMDB adds person search, character information, biographies, galleries, and streaming-provider data.

## TMDB setup

TMDB is optional. To enable its extra features, open:

Help > TMDB Settings

Paste either a TMDB v3 API key or v4 read access token. The app saves it in the platform credential vault. It is not written to project files or shown again in the settings dialog.

For development or CI, the credential can instead be supplied through `TMDB_API_KEY`. The environment variable takes precedence over the saved credential.

Streaming availability defaults to the US region. Set `TMDB_WATCH_REGION` to another two-letter region code when launching the app if needed.

## Requirements

- Rust stable with Cargo
- A Slint-supported desktop environment
- Linux builds may require the usual GTK/font/OpenGL development runtime libraries for the selected Slint backend
- Windows builds require Rust's MSVC toolchain plus Visual Studio C++ build tools.

The GUI uses Slint 1.19.1 and the native winit backend.

## Install on Linux

The installer builds the release binary and installs it with a desktop entry and icon. It installs per-user by default and does not require root:

```sh
./install.sh
```

System-wide installation:

```sh
sudo ./install.sh --prefix /usr/local
```

Uninstall:

```sh
./install.sh --uninstall
```

Use the same `--prefix` during uninstall if it was changed during installation.

## Install on Windows

Run the script that matches your Windows architecture from PowerShell. Both scripts build a release executable, install it per-user, and create a Start menu shortcut.

Windows x64:

```powershell
powershell -ExecutionPolicy Bypass -File .\install-windows-x64.ps1
```

Windows ARM64:

```powershell
powershell -ExecutionPolicy Bypass -File .\install-windows-arm64.ps1
```

The ARM64 script builds the native `aarch64-pc-windows-msvc` target. Install the Visual Studio C++ ARM64 build tools before running it.

Both installers accept these optional parameters:

```powershell
-SkipBuild                         # Use an existing target/<architecture>/release build
-Prefix "C:\Apps\Movie Grader"       # Override the install directory
-Uninstall                          # Remove the installation and Start menu shortcut
```

For example:

```powershell
powershell -ExecutionPolicy Bypass -File .\install-windows-x64.ps1 -Uninstall
```

## Build and run

To build and run without installing:

```sh
git clone https://github.com/vamsidharr/movie-grader.git
cd movie-grader
cargo run
```

Release build:

```sh
cargo build --release
./target/release/movie-grader
```

## Development checks

```sh
cargo fmt --check
cargo test
cargo clippy --all-targets --all-features -- -D warnings
cargo audit
cargo build --release
```

The last command requires `cargo-audit` to be installed separately.

Live smoke checks are also available without opening the GUI:

```sh
cargo run -- --full-test "Inception" movie
cargo run -- --top-test movie Popular
cargo run -- --top-test tv Popular
```

These commands contact the configured upstream services and therefore require network access.

## Project layout

- `src/main.rs` - networking, provider parsers, caches, state, and app callbacks
- `ui/app.ui.slint` - Slint window, menus, lists, galleries, and responsive layout
- `ui/assets/app-icon.svg` - application icon
- `build.rs` - Slint UI compilation
- `install.sh` - Linux installer
- `install-windows-x64.ps1` - native Windows x64 installer
- `install-windows-arm64.ps1` - native Windows ARM64 installer

## Privacy and caching

- TMDB credentials are stored through the operating system keyring.
- Search and detail results are cached in memory only and are bounded for the app session.
- Downloaded gallery images are cached under the operating system cache directory.
- Network responses and image downloads are size-limited before parsing or decoding.

## License

Licensed under the [MIT License](LICENSE).

This project is an independent aggregation client and is not affiliated with IMDb, Rotten Tomatoes, Metacritic, Letterboxd, or TMDB. Their names and data remain the property of their respective owners; follow each provider's applicable terms of use when deploying or redistributing the app.
