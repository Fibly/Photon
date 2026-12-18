# Command Line and Windowed Player

The binary is `media_playback_engine`. Its behavior depends on which features it
was built with.

## Feature-dependent behavior

| Build | No args | `<source>` | `--cli <source>` | `--window <source>` |
| --- | --- | --- | --- | --- |
| `ffmpeg audio vulkan` | usage | windowed | terminal CLI | windowed |
| `ffmpeg audio` | usage | terminal CLI | terminal CLI (ignored flag) | terminal CLI |
| without `ffmpeg`+`audio` | feature hint | feature hint | feature hint | feature hint |

The `--cli` / `--window` switch is only parsed in the full-stack build
(`src/main.rs`).

## Transport options

Both the windowed and CLI player accept these flags before the source
(processed in `src/main.rs::parse_source_options`):

| Flag | Value | Effect |
| --- | --- | --- |
| `--header` | `"Name: Value"` | HTTP header sent with the source's requests (repeatable) |
| `--user-agent` | `<agent>` | HTTP user agent override |
| `--timeout` | `<millis>` | Connect/read timeout (`rw_timeout`) for the source |
| `--cache-dir` | `<path>` | Route the source through an on-disk block cache (`http-cache`) |

Example — a Jellyfin direct-stream URL with auth:

```powershell
cargo run --release --features full-stack -- `
  --header "Authorization: MediaBrowser Token=`"TOKEN`"" `
  --header "X-Emby-Token: TOKEN" `
  --cache-dir C:\Users\me\AppData\Local\player\cache `
  "https://server.example/Videos/abc/stream.mkv?Token=..."
```

Remote URIs are sanitized (query strings stripped) in logs and events, so
tokens never leak through `LoadFailed`/`SourceInfo`.

## Windowed player

```powershell
cargo run --release --features "ffmpeg audio vulkan" -- "C:\media\sample.mp4"
```

Controls:

| Key | Action |
| --- | --- |
| `Space` | Play / pause |
| `Left` | Seek −5 seconds |
| `Right` | Seek +5 seconds |
| `Q` or `Esc` | Quit |

Behavior:

- Opens a 1280×720 winit window and a Win32 Vulkan swapchain.
- Audio falls back to silent playback if the CPAL output cannot be initialized.
- Set `MEDIA_PLAYBACK_NULL_AUDIO=1` to force silent, wall-clock playback.
- The window title shows state, source, and presented frame count.

Implementation: `src/player.rs` (`run_windowed` / `WindowedApp`).

## Terminal CLI

```powershell
cargo run --release --features "ffmpeg audio vulkan" -- --cli "C:\media\sample.mp4"

# without vulkan, a bare source selects the CLI
cargo run --release --features "ffmpeg audio" -- "C:\media\sample.mp4"
```

The CLI loads and starts playback immediately, then prints:

```text
Playback started.
Commands: play | pause | seek <millis> | stop | load <path-or-uri> | quit
>
```

Commands:

| Command | Effect |
| --- | --- |
| `play` | Resume playback |
| `pause` | Pause playback |
| `seek <millis>` | Seek to an absolute media time in milliseconds |
| `stop` | Stop and rewind to the start (state becomes `Idle`) |
| `load <path-or-uri>` | Load a new source; must `play` afterward if stopped |
| `quit` / `exit` | Shut down and print usage |

Notes:

- Empty lines are ignored; unknown commands print an error.
- `seek` requires an integer; decimals are rejected.
- After `stop`, the runtime is `Idle`; call `load` before `play` again.
- On exit the runtime shuts down cleanly.

Implementation: `src/main.rs` (`run_cli`).

## `--doctor`

```powershell
cargo run -- --doctor
```

Prints a pass/fail checklist for the FFmpeg/Vulkan prerequisites (details in
[getting-started.md](getting-started.md)). It exits without starting playback.

## Environment variables

| Variable | Effect |
| --- | --- |
| `MEDIA_PLAYBACK_NULL_AUDIO` | Any value forces silent, wall-clock playback in the windowed player |
| `MEDIA_PLAYBACK_TEST_MEDIA` | Used by integration tests; not read by the binary |

## Exit behavior

- `--doctor` always exits successfully after printing the report.
- Missing source prints usage.
- Windowed errors (window, Vulkan, load) are printed to stderr and the event
  loop exits.
- CLI command errors are printed but do not terminate the loop.
