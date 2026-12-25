use std::env;
use std::fs::File;
use std::io::{self, Write};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::thread;
use std::time::Duration;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum TestMode {
    Base,
    Delay([u32; 4]),
    Kill,
    Loss(u32),
}

impl TestMode {
    fn parse_line(input: &str) -> Result<Option<Self>, String> {
        let parts: Vec<&str> = input.split_whitespace().collect();
        let Some((&cmd, args)) = parts.split_first() else {
            return Ok(None);
        };

        match cmd.to_ascii_lowercase().as_str() {
            "1" | "base" | "basetest" => {
                if !args.is_empty() {
                    return Err("basetest does not take arguments".to_string());
                }
                Ok(Some(Self::Base))
            }
            "2" | "delay" | "delaytest" => {
                if args.is_empty() {
                    return Ok(Some(Self::Delay([100, 20, 0, 0])));
                }
                if args.len() != 4 {
                    return Err(
                        "delaytest expects 4 delays (e.g. `delaytest 100 20 0 0`) or no args".to_string(),
                    );
                }
                let mut delays = [0u32; 4];
                for (i, tok) in args.iter().enumerate() {
                    delays[i] = tok
                        .parse::<u32>()
                        .map_err(|_| format!("invalid delay value '{}'", tok))?;
                }
                Ok(Some(Self::Delay(delays)))
            }
            "3" | "kill" | "killtest" => {
                if !args.is_empty() {
                    return Err("killtest does not take arguments".to_string());
                }
                Ok(Some(Self::Kill))
            }
            "4" | "loss" | "losstest" => {
                if args.is_empty() {
                    return Ok(Some(Self::Loss(5)));
                }
                if args.len() != 1 {
                    return Err(
                        "losstest expects 1 loss percentage (e.g. `losstest 5`) or no args".to_string(),
                    );
                }
                let pct = args[0]
                    .parse::<u32>()
                    .map_err(|_| format!("invalid loss value '{}'", args[0]))?;
                Ok(Some(Self::Loss(pct)))
            }
            _ => Err(format!(
                "Unknown command '{}'. Use: basetest, losstest [pct], delaytest [d1 d2 d3 d4], killtest, clear, exit",
                cmd
            )),
        }
    }

    fn slug(self) -> &'static str {
        match self {
            Self::Base => "basetest",
            Self::Delay(_) => "delaytest",
            Self::Kill => "killtest",
            Self::Loss(_) => "losstest",
        }
    }

    fn needs_netem(self) -> bool {
        matches!(self, Self::Delay(_) | Self::Loss(_))
    }
}

struct ActiveCapture {
    child: Child,
    path: PathBuf,
    #[cfg(unix)]
    used_sudo: bool,
}

fn is_process_alive(child: &mut Child) -> bool {
    match child.try_wait() {
        Ok(Some(_)) => false,
        Ok(None) => true,
        Err(_) => false,
    }
}

fn start_pcap_capture(dir: &Path, _mode: TestMode) -> Option<ActiveCapture> {
    let path = dir.join("trace.pcap");
    let err_path = dir.join("pcap.err");
    let _ = File::create(&path);

    #[cfg(unix)]
    {
        let has_tcpdump = Command::new("sh")
            .args(["-c", "command -v tcpdump >/dev/null 2>&1"])
            .status()
            .map(|s| s.success())
            .unwrap_or(false);

        let use_sudo = Command::new("sudo")
            .args(["-n", "true"])
            .status()
            .map(|s| s.success())
            .unwrap_or(false);

        if has_tcpdump {
            for iface in ["lo", "any"] {
                let err_file = File::create(&err_path).ok();
                let stderr_cfg = err_file
                    .and_then(|f| f.try_clone().ok())
                    .map(Stdio::from)
                    .unwrap_or_else(Stdio::null);

                let mut cmd = if use_sudo {
                    let mut c = Command::new("sudo");
                    c.args(["-n", "tcpdump"]);
                    c
                } else {
                    Command::new("tcpdump")
                };

                if let Ok(mut child) = cmd
                    .args(["-i", iface, "-U", "-n", "-w"])
                    .arg(&path)
                    .arg("udp")
                    .stdin(Stdio::null())
                    .stdout(Stdio::null())
                    .stderr(stderr_cfg)
                    .spawn()
                {
                    thread::sleep(Duration::from_millis(300));
                    if is_process_alive(&mut child) {
                        println!(
                            "[pcap] Capturing UDP on {iface} -> {}",
                            path.display()
                        );
                        return Some(ActiveCapture {
                            child,
                            path,
                            used_sudo: use_sudo,
                        });
                    }
                }
            }
        }

        for iface in ["lo", "any"] {
            if let Ok(mut child) = Command::new("dumpcap")
                .args(["-i", iface, "-f", "udp", "-w"])
                .arg(&path)
                .stdin(Stdio::null())
                .stdout(Stdio::null())
                .stderr(Stdio::null())
                .spawn()
            {
                thread::sleep(Duration::from_millis(300));
                if is_process_alive(&mut child) {
                    println!(
                        "[pcap] Capturing UDP on {iface} (dumpcap) -> {}",
                        path.display()
                    );
                    return Some(ActiveCapture {
                        child,
                        path,
                        used_sudo: false,
                    });
                }
            }
        }

        eprintln!(
            "[pcap] Failed to start capture; see {}",
            err_path.display()
        );
        None
    }

    #[cfg(windows)]
    {
        let _ = &err_path;
        let dumpcap_candidates = [
            PathBuf::from("dumpcap.exe"),
            PathBuf::from(r"C:\Program Files\Wireshark\dumpcap.exe"),
            PathBuf::from(r"C:\Program Files (x86)\Wireshark\dumpcap.exe"),
        ];

        for bin in dumpcap_candidates {
            if let Ok(mut child) = Command::new(&bin)
                .args(["-i", r"\Device\NPF_Loopback", "-f", "udp", "-w"])
                .arg(&path)
                .stdin(Stdio::null())
                .stdout(Stdio::null())
                .stderr(Stdio::null())
                .spawn()
            {
                thread::sleep(Duration::from_millis(300));
                if is_process_alive(&mut child) {
                    println!("[pcap] Capturing UDP on Loopback -> {}", path.display());
                    return Some(ActiveCapture { child, path });
                }
            }
        }

        eprintln!("[pcap] Skipped: Wireshark/Npcap `dumpcap.exe` not found on Windows.");
        None
    }
}

fn stop_pcap_capture(capture: &mut Option<ActiveCapture>) {
    if let Some(mut cap) = capture.take() {
        #[cfg(unix)]
        {
            let pid = cap.child.id().to_string();
            if cap.used_sudo {
                let _ = Command::new("sudo")
                    .args(["-n", "pkill", "-INT", "-P", &pid])
                    .status();
                let _ = Command::new("sudo")
                    .args(["-n", "kill", "-INT", &pid])
                    .status();
            } else {
                let _ = Command::new("kill").args(["-INT", &pid]).status();
            }
            thread::sleep(Duration::from_millis(250));
        }
        let _ = cap.child.kill();
        let _ = cap.child.wait();
        println!("[pcap] Saved trace to {}", cap.path.display());
    }
}

fn exe_dir() -> PathBuf {
    env::current_exe()
        .ok()
        .and_then(|p| p.parent().map(Path::to_path_buf))
        .unwrap_or_else(|| PathBuf::from("."))
}

fn bin_path(dir: &Path, name: &str) -> PathBuf {
    #[cfg(windows)]
    return dir.join(format!("{name}.exe"));
    #[cfg(not(windows))]
    return dir.join(name);
}

#[cfg(unix)]
fn is_wsl() -> bool {
    std::fs::read_to_string("/proc/version")
        .map(|s| {
            let l = s.to_ascii_lowercase();
            l.contains("microsoft") || l.contains("wsl")
        })
        .unwrap_or(false)
}

#[cfg(unix)]
fn find_tc() -> Option<String> {
    for p in ["/usr/sbin/tc", "/sbin/tc", "/usr/bin/tc"] {
        if Path::new(p).exists() {
            return Some(p.to_string());
        }
    }
    Command::new("tc").arg("-V").output().ok().map(|_| "tc".to_string())
}

#[cfg(unix)]
fn run_sudo_sh(script: &str) -> Result<(), String> {
    let v = Command::new("sudo").arg("-v").status().map_err(|e| e.to_string())?;
    if !v.success() {
        return Err("sudo authentication cancelled or failed".to_string());
    }
    let out = Command::new("sudo")
        .args(["sh", "-c", script])
        .output()
        .map_err(|e| e.to_string())?;
    if out.status.success() {
        Ok(())
    } else {
        Err(String::from_utf8_lossy(&out.stderr).trim().to_string())
    }
}

#[cfg(unix)]
fn clear_lo_netem() {
    let Some(tc) = find_tc() else {
        return;
    };
    if Command::new("sudo")
        .args(["-n", "true"])
        .status()
        .map(|s| s.success())
        .unwrap_or(false)
    {
        let cmd = format!("{tc} qdisc del dev lo root 2>/dev/null || true");
        let _ = Command::new("sudo").args(["-n", "sh", "-c", &cmd]).status();
    } else if run_sudo_sh(&format!("{tc} qdisc del dev lo root 2>/dev/null || true")).is_ok() {
        println!("[netem] Cleared lo qdisc.");
    }
}

#[cfg(unix)]
fn setup_netem(mode: TestMode) -> bool {
    let Some(tc) = find_tc() else {
        eprintln!("[netem] tc not found; using app-level fallback env vars.");
        return false;
    };

    if mode == TestMode::Base || mode == TestMode::Kill {
        clear_lo_netem();
        return true;
    }

    let script = match mode {
        TestMode::Loss(pct) => format!(
            "modprobe sch_netem 2>/dev/null || true; \
             {tc} qdisc del dev lo root 2>/dev/null || true; \
             {tc} qdisc add dev lo root netem loss {pct}%"
        ),
        TestMode::Delay(delays) => format!(
            "modprobe sch_netem sch_htb cls_u32 2>/dev/null || true; \
             {tc} qdisc del dev lo root 2>/dev/null || true; \
             {tc} qdisc add dev lo root handle 1: htb default 10 && \
             {tc} class add dev lo parent 1: classid 1:10 htb rate 1000mbit && \
             {tc} class add dev lo parent 1: classid 1:20 htb rate 1000mbit && \
             {tc} qdisc add dev lo parent 1:20 handle 20: netem delay {}ms && \
             {tc} class add dev lo parent 1: classid 1:30 htb rate 1000mbit && \
             {tc} qdisc add dev lo parent 1:30 handle 30: netem delay {}ms",
            delays[0], delays[1]
        ),
        TestMode::Base | TestMode::Kill => unreachable!(),
    };

    match run_sudo_sh(&script) {
        Ok(()) => {
            match mode {
                TestMode::Loss(pct) => println!("[netem] Applied {pct}% loss qdisc on lo."),
                TestMode::Delay(delays) => {
                    println!("[netem] Applied HTB+netem qdisc on lo (delays={delays:?}ms).")
                }
                _ => {}
            }
            true
        }
        Err(err) => {
            eprintln!("[netem] Kernel tc failed on this host: {err}");
            if let TestMode::Delay(delays) = mode {
                let avg = (delays.iter().sum::<u32>() / 4).max(1);
                let fallback = format!(
                    "{tc} qdisc del dev lo root 2>/dev/null || true; {tc} qdisc add dev lo root netem delay {avg}ms"
                );
                if run_sudo_sh(&fallback).is_ok() {
                    eprintln!("[netem] Fell back to root netem delay {avg}ms.");
                    return true;
                }
            }
            eprintln!("[netem] Continuing with app-level fallback env vars.");
            false
        }
    }
}

#[cfg(unix)]
fn attach_client_delay_filter(class_id: &str, seen_ports: &mut Vec<String>) {
    let Some(tc) = find_tc() else {
        return;
    };
    if !Command::new("sudo")
        .args(["-n", "true"])
        .status()
        .map(|s| s.success())
        .unwrap_or(false)
    {
        return;
    }

    let mut found_port: Option<String> = None;
    for _ in 0..30 {
        if let Ok(out) = Command::new("sudo").args(["-n", "ss", "-tunap"]).output() {
            let text = String::from_utf8_lossy(&out.stdout);
            for line in text.lines() {
                if !line.contains("users:((\"client\"") {
                    continue;
                }
                if let Some(peer) = line.split_whitespace().nth(4) {
                    if let Some(port) = peer.rsplit(':').next() {
                        if port != "9000"
                            && port.chars().all(|c| c.is_ascii_digit())
                            && !seen_ports.iter().any(|p| p == port)
                        {
                            found_port = Some(port.to_string());
                            break;
                        }
                    }
                }
            }
        }
        if found_port.is_some() {
            break;
        }
        thread::sleep(Duration::from_millis(100));
    }

    if let Some(port) = found_port {
        seen_ports.push(port.clone());
        let script = format!(
            "{tc} filter add dev lo protocol ip parent 1:0 prio 1 u32 match ip sport {port} 0xffff flowid {class_id} 2>/dev/null || true; \
             {tc} filter add dev lo protocol ip parent 1:0 prio 1 u32 match ip dport {port} 0xffff flowid {class_id} 2>/dev/null || true"
        );
        let _ = Command::new("sudo").args(["-n", "sh", "-c", &script]).status();
    }
}

fn shell_quote(s: &str) -> String {
    format!("'{}'", s.replace('\'', "'\\''"))
}

fn build_run_cmd(mode: TestMode, role: &str, client_idx: Option<u8>, kernel_netem_ok: bool) -> String {
    let mut env_parts = Vec::new();
    match mode {
        TestMode::Kill if role == "server" || client_idx == Some(2) => {
            env_parts.push("KILL_AT_HALF=1".to_string())
        }
        TestMode::Delay(delays) if !kernel_netem_ok => {
            let ms = client_idx
                .and_then(|i| delays.get((i - 1) as usize).copied())
                .unwrap_or(0);
            env_parts.push(format!("SIM_DELAY_MS={ms}"));
        }
        TestMode::Loss(pct) if !kernel_netem_ok => {
            env_parts.push(format!("SIM_LOSS_PCT={pct}"));
        }
        _ => {}
    }

    if env_parts.is_empty() {
        format!("./{role}")
    } else {
        format!("{} ./{role}", env_parts.join(" "))
    }
}

#[cfg(unix)]
fn open_window_unix(
    dir: &Path,
    title: &str,
    run_cmd: &str,
    first_window: bool,
    chosen_term: &mut Option<String>,
) -> bool {
    let dir_s = dir.to_string_lossy();
    let inner = format!("cd {} && {run_cmd}; exec bash", shell_quote(&dir_s));

    if is_wsl() {
        let distro = env::var("WSL_DISTRO_NAME").ok();
        let mut wsl_args = Vec::new();
        if let Some(d) = &distro {
            wsl_args.push("-d".to_string());
            wsl_args.push(d.clone());
        }
        wsl_args.push("--cd".to_string());
        wsl_args.push(dir_s.to_string());
        wsl_args.extend(["bash".to_string(), "-lc".to_string(), inner.clone()]);

        if Command::new("wt.exe").arg("-v").output().is_ok() {
            let mut wt = Command::new("wt.exe");
            wt.args(["-w", "0", "nt", "--title", title, "wsl.exe"]);
            wt.args(&wsl_args);
            return wt.spawn().is_ok();
        }
        if Path::new("/mnt/c/Windows/System32/cmd.exe").exists() {
            let mut cmd = Command::new("/mnt/c/Windows/System32/cmd.exe");
            cmd.args(["/c", "start", title, "wsl.exe"]);
            cmd.args(&wsl_args);
            return cmd.spawn().is_ok();
        }
    }

    if env::var_os("DISPLAY").is_none() && env::var_os("WAYLAND_DISPLAY").is_none() {
        return false;
    }

    if let Ok(override_cmd) = env::var("TERMINAL_CMD") {
        let parts: Vec<&str> = override_cmd.split_whitespace().collect();
        if let Some((prog, rest)) = parts.split_first() {
            return Command::new(prog)
                .args(rest)
                .args(["bash", "-lc", &inner])
                .spawn()
                .is_ok();
        }
    }

    if chosen_term.is_none() {
        for cand in [
            "ptyxis",
            "gnome-terminal",
            "konsole",
            "xfce4-terminal",
            "foot",
            "alacritty",
            "kitty",
            "wezterm",
            "tilix",
            "ghostty",
            "mate-terminal",
            "lxterminal",
            "terminator",
            "xterm",
            "x-terminal-emulator",
        ] {
            if Command::new("sh")
                .args(["-c", &format!("command -v {cand} >/dev/null 2>&1")])
                .status()
                .map(|s| s.success())
                .unwrap_or(false)
            {
                *chosen_term = Some(cand.to_string());
                break;
            }
        }
    }

    let Some(term) = chosen_term.as_deref() else {
        return false;
    };

    let res = match term {
        "ptyxis" => {
            let mode_flag = if first_window { "--new-window" } else { "--tab" };
            Command::new("ptyxis")
                .args([
                    mode_flag,
                    &format!("--title={title}"),
                    &format!("--working-directory={dir_s}"),
                    "--",
                    "bash",
                    "-lc",
                    &inner,
                ])
                .spawn()
        }
        "gnome-terminal" => Command::new("gnome-terminal")
            .args([
                "--tab",
                &format!("--title={title}"),
                &format!("--working-directory={dir_s}"),
                "--",
                "bash",
                "-lc",
                &inner,
            ])
            .spawn(),
        "konsole" => Command::new("konsole")
            .args([
                "--new-tab",
                "-p",
                &format!("tabtitle={title}"),
                "--workdir",
                &dir_s,
                "-e",
                "bash",
                "-lc",
                &inner,
            ])
            .spawn(),
        "xfce4-terminal" => Command::new("xfce4-terminal")
            .args([
                "--tab",
                &format!("--title={title}"),
                &format!("--working-directory={dir_s}"),
                "-e",
                &format!("bash -lc {}", shell_quote(&inner)),
            ])
            .spawn(),
        "kitty" => Command::new("kitty")
            .args(["-d", &dir_s, "--title", title, "bash", "-lc", &inner])
            .spawn(),
        "alacritty" => Command::new("alacritty")
            .args(["--working-directory", &dir_s, "-T", title, "-e", "bash", "-lc", &inner])
            .spawn(),
        "foot" => Command::new("foot")
            .args(["-D", &dir_s, "-T", title, "bash", "-lc", &inner])
            .spawn(),
        "wezterm" => Command::new("wezterm")
            .args(["start", "--cwd", &dir_s, "--", "bash", "-lc", &inner])
            .spawn(),
        _ => Command::new(term).args(["-e", "bash", "-lc", &inner]).spawn(),
    };

    res.is_ok()
}

fn spawn_background_fallback(
    dir: &Path,
    role: &str,
    log_name: &str,
    mode: TestMode,
    client_idx: Option<u8>,
) {
    let exe = bin_path(dir, role);
    let log = File::create(dir.join(log_name)).ok();
    let mut cmd = Command::new(exe);
    cmd.current_dir(dir);
    match mode {
        TestMode::Kill if role == "server" || client_idx == Some(2) => {
            cmd.env("KILL_AT_HALF", "1");
        }
        TestMode::Delay(delays) => {
            let ms = client_idx
                .and_then(|i| delays.get((i - 1) as usize).copied())
                .unwrap_or(0);
            cmd.env("SIM_DELAY_MS", ms.to_string());
        }
        TestMode::Loss(pct) => {
            cmd.env("SIM_LOSS_PCT", pct.to_string());
        }
        _ => {}
    }
    if let Some(f) = log {
        let err_stdio = match f.try_clone() {
            Ok(cloned) => Stdio::from(cloned),
            Err(_) => Stdio::null(),
        };
        cmd.stdin(Stdio::null())
            .stdout(Stdio::from(f))
            .stderr(err_stdio);
    }

    let _ = cmd.spawn();
}

fn run_test(dir: &Path, mode: TestMode, active_capture: &mut Option<ActiveCapture>) {
    stop_pcap_capture(active_capture);

    #[cfg(unix)]
    let kernel_netem_ok = setup_netem(mode);
    #[cfg(not(unix))]
    let kernel_netem_ok = false;

    *active_capture = start_pcap_capture(dir, mode);

    #[cfg(unix)]
    let mut chosen_term: Option<String> = None;
    #[cfg(unix)]
    let mut seen_ports: Vec<String> = Vec::new();

    let tasks: Vec<(&str, &str, String, Option<u8>)> = vec![
        (
            "Central Server",
            "server",
            build_run_cmd(mode, "server", None, kernel_netem_ok),
            None,
        ),
        (
            "Client 1",
            "client",
            build_run_cmd(mode, "client", Some(1), kernel_netem_ok),
            Some(1),
        ),
        (
            "Client 2",
            "client",
            build_run_cmd(mode, "client", Some(2), kernel_netem_ok),
            Some(2),
        ),
        (
            "Client 3",
            "client",
            build_run_cmd(mode, "client", Some(3), kernel_netem_ok),
            Some(3),
        ),
        (
            "Client 4",
            "client",
            build_run_cmd(mode, "client", Some(4), kernel_netem_ok),
            Some(4),
        ),
    ];

    for (idx, (title, role, run_cmd, client_idx)) in tasks.iter().enumerate() {
        #[cfg(windows)]
        {
            use std::os::windows::process::CommandExt;
            let _ = (title, run_cmd);
            const CREATE_NEW_CONSOLE: u32 = 0x0000_0010;
            let mut cmd = Command::new(bin_path(dir, role));
            cmd.current_dir(dir).creation_flags(CREATE_NEW_CONSOLE);
            match mode {
                TestMode::Kill if *role == "server" || *client_idx == Some(2) => {
                    cmd.env("KILL_AT_HALF", "1");
                }
                TestMode::Delay(delays) => {
                    let ms = client_idx
                        .and_then(|i| delays.get((i - 1) as usize).copied())
                        .unwrap_or(0);
                    cmd.env("SIM_DELAY_MS", ms.to_string());
                }
                TestMode::Loss(pct) => {
                    cmd.env("SIM_LOSS_PCT", pct.to_string());
                }
                _ => {}
            }
            let _ = cmd.spawn();
        }

        #[cfg(unix)]
        {
            let log_name = match client_idx {
                None => "server.log".to_string(),
                Some(n) => format!("client_{n}.log"),
            };
            if !open_window_unix(dir, title, run_cmd, idx == 0, &mut chosen_term) {
                spawn_background_fallback(dir, role, &log_name, mode, *client_idx);
            }
            if kernel_netem_ok {
                if let TestMode::Delay(_) = mode {
                    match *client_idx {
                        Some(1) => attach_client_delay_filter("1:20", &mut seen_ports),
                        Some(2) => attach_client_delay_filter("1:30", &mut seen_ports),
                        _ => {}
                    }
                }
            }
        }

        if idx == 0 {
            thread::sleep(Duration::from_millis(500));
        } else {
            thread::sleep(Duration::from_millis(150));
        }
    }

    println!("Started {} (kernel_netem={kernel_netem_ok}).", mode.slug());
    if mode.needs_netem() && !kernel_netem_ok {
        println!(
            "Note: check `sudo -v` and `modprobe sch_netem sch_htb` if you need kernel-level shaping."
        );
    }
}

fn main() {
    let dir = exe_dir();
    let mut active_capture: Option<ActiveCapture> = None;

    for req in ["server", "client"] {
        let p = bin_path(&dir, req);
        if !p.exists() {
            eprintln!("Missing required binary: {}", p.display());
            std::process::exit(1);
        }
    }

    println!("Fris2Fris test runner ready in {}", dir.display());
    println!("Commands: basetest | losstest [pct] | delaytest [d1 d2 d3 d4] | killtest | clear | exit");

    // Optional single initial test if passed on CLI, then continue waiting for input.
    let cli_args: Vec<String> = env::args().skip(1).collect();
    if !cli_args.is_empty() {
        let joined = cli_args.join(" ");
        match TestMode::parse_line(&joined) {
            Ok(Some(mode)) => run_test(&dir, mode, &mut active_capture),
            Ok(None) => {}
            Err(err) => eprintln!("{err}"),
        }
    }

    let stdin = io::stdin();
    loop {
        print!("Fris2Fris> ");
        if io::stdout().flush().is_err() {
            break;
        }

        let mut line = String::new();
        match stdin.read_line(&mut line) {
            Ok(0) => {
                stop_pcap_capture(&mut active_capture);
                break; // EOF (Ctrl+D)
            }
            Ok(_) => {
                let cmd = line.trim();
                if cmd.is_empty() {
                    continue;
                }
                match cmd.to_ascii_lowercase().as_str() {
                    "exit" | "quit" | "q" => {
                        stop_pcap_capture(&mut active_capture);
                        break;
                    }
                    "clear" | "stop" => {
                        stop_pcap_capture(&mut active_capture);
                        #[cfg(unix)]
                        clear_lo_netem();
                        println!("Cleared loopback netem (if permitted).");
                    }
                    _ => match TestMode::parse_line(cmd) {
                        Ok(Some(mode)) => run_test(&dir, mode, &mut active_capture),
                        Ok(None) => {}
                        Err(err) => println!("{err}"),
                    },
                }
            }
            Err(e) => {
                eprintln!("Failed to read input: {e}");
                stop_pcap_capture(&mut active_capture);
                break;
            }
        }
    }
}
