use std::{
    env,
    ffi::OsStr,
    path::{Path, PathBuf},
    process::Command,
};

#[cfg(all(feature = "ffmpeg", feature = "audio"))]
use std::io::{self, BufRead, Write};

#[cfg(all(feature = "ffmpeg", feature = "audio"))]
use media_playback_engine::{
    audio::CpalAudioOutputConfig, core::MediaTime, demuxer::MediaSource, engine::EngineBuilder,
};

fn main() -> anyhow::Result<()> {
    let mut args = env::args();
    let binary_name = args
        .next()
        .unwrap_or_else(|| "media_playback_engine".to_string());
    let first_arg = args.next();

    if matches!(first_arg.as_deref(), Some("--doctor")) {
        run_doctor(&binary_name);
        return Ok(());
    }

    #[cfg(all(feature = "ffmpeg", feature = "audio", feature = "vulkan"))]
    {
        let mut windowed_mode = true;
        let mut positional: Vec<String> = Vec::new();
        if let Some(first) = first_arg {
            match first.as_str() {
                "--cli" => windowed_mode = false,
                "--window" => {}
                other => positional.push(other.to_string()),
            }
        }
        for arg in args {
            positional.push(arg);
        }

        let (source_uri, options) = parse_source_options(&positional)?;
        let Some(source_uri) = source_uri else {
            print_usage(&binary_name);
            return Ok(());
        };
        let source = MediaSource::new(source_uri).with_options(options);

        if windowed_mode {
            return media_playback_engine::player::run_windowed(source);
        }
        run_cli(&binary_name, source)
    }

    #[cfg(all(feature = "ffmpeg", feature = "audio", not(feature = "vulkan")))]
    {
        let mut positional: Vec<String> = Vec::new();
        if let Some(first) = first_arg {
            positional.push(first);
        }
        for arg in args {
            positional.push(arg);
        }
        let (source_uri, options) = parse_source_options(&positional)?;
        let Some(source_uri) = source_uri else {
            print_usage(&binary_name);
            return Ok(());
        };
        return run_cli(&binary_name, MediaSource::new(source_uri).with_options(options));
    }

    #[cfg(not(all(feature = "ffmpeg", feature = "audio")))]
    {
        let _ = first_arg;
        print_feature_hint(&binary_name);
        Ok(())
    }
}

#[cfg(all(feature = "ffmpeg", feature = "audio"))]
fn run_cli(binary_name: &str, source: MediaSource) -> anyhow::Result<()> {
    let mut runtime = EngineBuilder::new()
        .with_ffmpeg_cpal_audio_output(CpalAudioOutputConfig::default())
        .build()?;

    runtime.load(source)?;
    runtime.play()?;

    println!(
        "Playback started.\n\
         Commands: play | pause | seek <millis> | stop | load <path-or-uri> | quit"
    );

    let stdin = io::stdin();
    let mut input = stdin.lock();
    let mut line = String::new();

    loop {
        print!("> ");
        io::stdout().flush()?;

        line.clear();
        let read = input.read_line(&mut line)?;
        if read == 0 {
            break;
        }

        let command = line.trim();
        if command.is_empty() {
            continue;
        }

        if command.eq_ignore_ascii_case("quit") || command.eq_ignore_ascii_case("exit") {
            break;
        }

        let execution = if command.eq_ignore_ascii_case("play") {
            runtime.play()
        } else if command.eq_ignore_ascii_case("pause") {
            runtime.pause()
        } else if command.eq_ignore_ascii_case("stop") {
            runtime.stop()
        } else if let Some(rest) = command.strip_prefix("seek ") {
            match rest.trim().parse::<i64>() {
                Ok(millis) => runtime.seek(MediaTime::from_millis(millis), true),
                Err(_) => {
                    eprintln!("seek expects an integer millisecond value");
                    continue;
                }
            }
        } else if let Some(rest) = command.strip_prefix("load ") {
            let source = rest.trim();
            if source.is_empty() {
                eprintln!("load expects a non-empty path or uri");
                continue;
            }
            runtime.load(MediaSource::new(source))
        } else {
            eprintln!("unknown command: {command}");
            continue;
        };

        if let Err(err) = execution {
            eprintln!("command failed: {err}");
        }
    }

    runtime.shutdown()?;
    println!("Playback runtime stopped.");
    print_usage(binary_name);
    Ok(())
}

/// Parses CLI transport options into a [`media_playback_engine::demuxer::SourceOptions`].
///
/// Recognized flags (each followed by one value):
/// `--header "Name: Value"`, `--user-agent <agent>`, `--timeout <millis>`,
/// `--cache-dir <path>`. Any other argument is the positional media source.
#[cfg(all(feature = "ffmpeg", feature = "audio"))]
fn parse_source_options(
    args: &[String],
) -> anyhow::Result<(
    Option<String>,
    media_playback_engine::demuxer::SourceOptions,
)> {
    use media_playback_engine::demuxer::SourceOptions;
    use std::{path::PathBuf, time::Duration};

    let next_value = |args: &[String], index: usize, name: &str| -> anyhow::Result<String> {
        args.get(index + 1)
            .cloned()
            .ok_or_else(|| anyhow::anyhow!("{name} expects a value"))
    };

    let mut source: Option<String> = None;
    let mut options = SourceOptions::default();
    let mut index = 0;
    while index < args.len() {
        let arg = args[index].as_str();
        match arg {
            "--header" => {
                let value = next_value(args, index, "--header")?;
                let Some((name, header_value)) = value.split_once(':') else {
                    anyhow::bail!("--header expects 'Name: Value', got '{value}'");
                };
                options = options.with_header(name.trim(), header_value.trim());
                index += 2;
            }
            "--user-agent" => {
                options = options.with_user_agent(next_value(args, index, "--user-agent")?);
                index += 2;
            }
            "--timeout" => {
                let millis: u64 = next_value(args, index, "--timeout")?
                    .parse()
                    .map_err(|_| anyhow::anyhow!("--timeout expects a millisecond integer"))?;
                options = options.with_timeout(Duration::from_millis(millis));
                index += 2;
            }
            "--cache-dir" => {
                let directory = next_value(args, index, "--cache-dir")?;
                let config = media_playback_engine::cache::SourceCacheConfig {
                    directory: PathBuf::from(directory),
                    ..media_playback_engine::cache::SourceCacheConfig::default()
                };
                let cache = media_playback_engine::cache::SourceCache::new(config)?;
                options = options.with_cache(cache, None);
                index += 2;
            }
            other => {
                if source.is_none() {
                    source = Some(other.to_string());
                } else {
                    anyhow::bail!("unexpected argument '{other}'");
                }
                index += 1;
            }
        }
    }
    Ok((source, options))
}

fn run_doctor(binary_name: &str) {    println!("Media Playback Engine doctor");
    println!("Inspecting FFmpeg build prerequisites...\n");

    let mut checks = Vec::new();

    let vcpkg_root_env = env::var_os("VCPKG_ROOT");
    let vcpkg_root = vcpkg_root_env.as_deref().map(PathBuf::from);
    match &vcpkg_root {
        Some(root) if root.exists() => checks.push(DoctorCheck::pass(
            "VCPKG_ROOT",
            format!("set to {}", root.display()),
        )),
        Some(root) => checks.push(DoctorCheck::fail(
            "VCPKG_ROOT",
            format!("set, but path does not exist: {}", root.display()),
        )),
        None => checks.push(DoctorCheck::fail("VCPKG_ROOT", "not set".to_string())),
    }

    let pkg_config_version = pkg_config_version();
    if let Some(version) = pkg_config_version.as_deref() {
        checks.push(DoctorCheck::pass(
            "pkg-config",
            format!("found version {version}"),
        ));
    } else {
        checks.push(DoctorCheck::fail(
            "pkg-config",
            "not found on PATH".to_string(),
        ));
    }

    let mut pkg_config_hits = Vec::new();
    if let Some(paths) = env::var_os("PKG_CONFIG_PATH") {
        for dir in split_paths(&paths) {
            let candidate = dir.join("libavutil.pc");
            if candidate.exists() {
                pkg_config_hits.push(candidate);
            }
        }
    }

    if pkg_config_hits.is_empty() {
        checks.push(DoctorCheck::fail(
            "PKG_CONFIG_PATH libavutil.pc",
            "not found".to_string(),
        ));
    } else {
        checks.push(DoctorCheck::pass(
            "PKG_CONFIG_PATH libavutil.pc",
            format!("found at {}", pkg_config_hits[0].display()),
        ));
    }

    let mut vcpkg_hits = Vec::new();
    if let Some(root) = vcpkg_root {
        let triplet_paths = [
            root.join("installed/x64-windows/lib/pkgconfig/libavutil.pc"),
            root.join("installed/x64-windows-static/lib/pkgconfig/libavutil.pc"),
        ];
        for path in triplet_paths {
            if path.exists() {
                vcpkg_hits.push(path);
            }
        }
    }

    if vcpkg_hits.is_empty() {
        checks.push(DoctorCheck::fail(
            "vcpkg libavutil.pc",
            "not found in installed/x64-windows*".to_string(),
        ));
    } else {
        checks.push(DoctorCheck::pass(
            "vcpkg libavutil.pc",
            format!("found at {}", vcpkg_hits[0].display()),
        ));
    }

    let libclang_path = find_libclang();
    if let Some(path) = libclang_path.as_ref() {
        checks.push(DoctorCheck::pass(
            "libclang.dll",
            format!("found at {}", path.display()),
        ));
    } else {
        checks.push(DoctorCheck::fail(
            "libclang.dll",
            "not found (install LLVM and set LIBCLANG_PATH to its bin folder)".to_string(),
        ));
    }

    #[cfg(feature = "vulkan")]
    let vulkan_loader_ready = {
        let loaded = || -> std::result::Result<(), String> {
            unsafe { ash::Entry::load() }
                .map(|_| ())
                .map_err(|err| err.to_string())
        };

        let ok = loaded().is_ok();
        if ok {
            checks.push(DoctorCheck::pass(
                "vulkan loader",
                "vulkan-1.dll loaded successfully".to_string(),
            ));
        } else {
            checks.push(DoctorCheck::fail(
                "vulkan loader",
                "could not load vulkan-1.dll (install a Vulkan runtime or GPU driver)".to_string(),
            ));
        }
        ok
    };

    #[cfg(feature = "ffmpeg")]
    if media_playback_engine::init_ffmpeg().is_ok() {
        checks.push(ffmpeg_capability_check());
    }

    for check in &checks {
        let status = if check.ok { "OK" } else { "MISSING" };
        println!("[{status}] {}: {}", check.name, check.detail);
    }

    let ffmpeg_ready = pkg_config_version.is_some()
        && (!pkg_config_hits.is_empty() || !vcpkg_hits.is_empty())
        && libclang_path.is_some();

    #[cfg(feature = "vulkan")]
    let ready = ffmpeg_ready && vulkan_loader_ready;
    #[cfg(not(feature = "vulkan"))]
    let ready = ffmpeg_ready;

    if ready {
        println!("\nEnvironment looks ready for FFmpeg feature builds.");
        println!(r#"Try: cargo check --features "ffmpeg audio""#);
        println!(r#"Then: cargo run --features "ffmpeg audio" -- <media-file>"#);
        return;
    }

    println!("\nFFmpeg prerequisites are incomplete.");
    println!("Recommended path (Windows):");
    println!("1) Install vcpkg and run: vcpkg install ffmpeg[network]:x64-windows");
    println!("2) Set VCPKG_ROOT to your vcpkg folder");
    println!("3) Run: vcpkg integrate install");
    println!("4) Install LLVM: winget install -e --id LLVM.LLVM");
    println!("5) Set LIBCLANG_PATH to your LLVM bin folder");
    println!("6) Reopen terminal, then run: cargo check --features \"ffmpeg audio\"");

    println!("\nManual install path is also possible:");
    println!("1) Install FFmpeg dev package that includes headers/libs and .pc files");
    println!("2) Set PKG_CONFIG_PATH to the folder containing libavutil.pc");
    println!("3) Install LLVM and set LIBCLANG_PATH to the LLVM bin folder");
    println!("4) Reopen terminal and rerun the cargo check command above");

    print_usage(binary_name);
}

/// Probes the linked FFmpeg build for adaptive-streaming capabilities: the
/// HLS demuxer (variant playlists) and network protocol support (HTTP(S)
/// transport). Informational — a build without network still plays local
/// HLS trees.
#[cfg(feature = "ffmpeg")]
fn ffmpeg_capability_check() -> DoctorCheck {
    use std::ffi::CStr;

    // Enumerate the compiled protocol handlers: the configuration string is
    // an unreliable marker for network support (vcpkg builds do not include
    // `--enable-network` in it even when the feature is on).
    let mut protocols: Vec<String> = Vec::new();
    unsafe {
        let mut opaque: *mut core::ffi::c_void = std::ptr::null_mut();
        loop {
            let raw = ffmpeg_next::ffi::avio_enum_protocols(&mut opaque, 0);
            if raw.is_null() {
                break;
            }
            protocols.push(CStr::from_ptr(raw).to_string_lossy().to_string());
        }
    }
    let http_enabled = protocols.iter().any(|protocol| protocol == "http")
        && protocols.iter().any(|protocol| protocol == "https");
    let hls_demuxer = unsafe {
        !ffmpeg_next::ffi::av_find_input_format(c"hls".as_ptr().cast()).is_null()
    };

    let protocol_list = if protocols.is_empty() {
        "none".to_string()
    } else {
        protocols.join(", ")
    };
    let detail = match (hls_demuxer, http_enabled) {
        (true, true) => format!(
            "HLS demuxer available; network protocols enabled, so HTTP(S) adaptive \
             sources work. Protocols: {protocol_list}"
        ),
        (true, false) => format!(
            "HLS demuxer available; network protocols disabled, so adaptive streaming is \
             limited to local/file playlists. Enable with \
             vcpkg install ffmpeg[network]:x64-windows. Protocols: {protocol_list}"
        ),
        (false, _) => format!(
            "HLS demuxer not available in this FFmpeg build; adaptive streaming is \
             unsupported. Protocols: {protocol_list}"
        ),
    };

    DoctorCheck {
        ok: hls_demuxer,
        name: "FFmpeg adaptive streaming",
        detail,
    }
}

fn print_usage(binary_name: &str) {
    println!("\nUsage:");
    println!("  {binary_name} --doctor");
    #[cfg(all(feature = "ffmpeg", feature = "audio", feature = "vulkan"))]
    {
        println!("  {binary_name} [--window] <media-path-or-uri>");
        println!("  {binary_name} --cli <media-path-or-uri>");
        println!("  Options: --header \"Name: Value\" | --user-agent <agent> | --timeout <millis> | --cache-dir <path>");
        println!(r#"Example: {binary_name} "C:\media\sample.mp4""#);
    }
    #[cfg(all(feature = "ffmpeg", feature = "audio", not(feature = "vulkan")))]
    {
        println!("  {binary_name} <media-path-or-uri>");
        println!("  Options: --header \"Name: Value\" | --user-agent <agent> | --timeout <millis> | --cache-dir <path>");
        println!(r#"Example: {binary_name} "C:\media\sample.mp4""#);
    }
    #[cfg(not(all(feature = "ffmpeg", feature = "audio")))]
    {
        println!(r#"  cargo run --features "ffmpeg audio vulkan" -- <media-path-or-uri>"#);
    }
}

#[cfg(not(all(feature = "ffmpeg", feature = "audio")))]
fn print_feature_hint(binary_name: &str) {
    eprintln!(
        "This binary requires `ffmpeg` and `audio` features for playback.\n\
         Use `{binary_name} --doctor` to inspect prerequisites,\n\
         then run: cargo run --features \"ffmpeg audio\" -- <media-file>"
    );
}

fn split_paths(paths: &OsStr) -> Vec<PathBuf> {
    env::split_paths(paths).collect()
}

fn find_libclang() -> Option<PathBuf> {
    if let Some(path) = env::var_os("LIBCLANG_PATH") {
        let directory = PathBuf::from(path);
        if let Some(candidate) = find_libclang_in_directory(&directory) {
            return Some(candidate);
        }
    }

    if let Some(path_var) = env::var_os("PATH") {
        for directory in split_paths(&path_var) {
            if let Some(candidate) = find_libclang_in_directory(&directory) {
                return Some(candidate);
            }
        }
    }

    let common_directories = [
        PathBuf::from(r"C:\Program Files\LLVM\bin"),
        PathBuf::from(
            r"C:\Program Files\Microsoft Visual Studio\2022\BuildTools\VC\Tools\Llvm\x64\bin",
        ),
        PathBuf::from(
            r"C:\Program Files\Microsoft Visual Studio\2022\Community\VC\Tools\Llvm\x64\bin",
        ),
    ];
    for directory in common_directories {
        if let Some(candidate) = find_libclang_in_directory(&directory) {
            return Some(candidate);
        }
    }

    None
}

fn find_libclang_in_directory(directory: &Path) -> Option<PathBuf> {
    if !directory.exists() {
        return None;
    }

    let files = ["libclang.dll", "clang.dll"];
    for file in files {
        let candidate = directory.join(file);
        if candidate.exists() {
            return Some(candidate);
        }
    }

    None
}

fn pkg_config_version() -> Option<String> {
    let output = Command::new("pkg-config").arg("--version").output().ok()?;
    if !output.status.success() {
        return None;
    }

    let version = String::from_utf8_lossy(&output.stdout).trim().to_string();
    if version.is_empty() {
        None
    } else {
        Some(version)
    }
}

struct DoctorCheck {
    name: &'static str,
    ok: bool,
    detail: String,
}

impl DoctorCheck {
    fn pass(name: &'static str, detail: String) -> Self {
        Self {
            name,
            ok: true,
            detail,
        }
    }

    fn fail(name: &'static str, detail: String) -> Self {
        Self {
            name,
            ok: false,
            detail,
        }
    }
}
