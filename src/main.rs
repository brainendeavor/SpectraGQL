use anyhow::Result;
use pingora::proxy::http_proxy_service_with_name;
use pingora::server::Server;
use pingora::server::configuration;
use spectragql::build_composite_service;
use spectragql::SpectraConfig;

fn main() -> Result<()> {
    // Handle `--explain <CODE> [--json]` offline before Pingora parses CLI flags.
    let raw_args: Vec<String> = std::env::args().collect();
    if let Some(pos) = raw_args.iter().position(|a| a == "--explain") {
        let code = raw_args.get(pos + 1).map(|s| s.as_str()).unwrap_or("");
        let as_json = raw_args.iter().any(|a| a == "--json");
        std::process::exit(spectragql::core::error_codes::handle_explain_cli(code, as_json));
    }

    env_logger::init();

    // Create server configuration
    let opt = configuration::Opt::parse_args();
    let mut server = Server::new(Some(opt))?;
    server.bootstrap();

    // When running in an interactive terminal, register a SIGHUP guard so that closing
    // the terminal window cleanly shuts down the process instead of leaving an orphaned zombie.
    #[cfg(unix)]
    {
        let is_interactive = unsafe {
            libc::isatty(libc::STDIN_FILENO) != 0 || libc::isatty(libc::STDOUT_FILENO) != 0
        };
        if is_interactive {
            unsafe {
                extern "C" fn handle_interactive_sighup(_: libc::c_int) {
                    unsafe {
                        libc::_exit(0);
                    }
                }
                libc::signal(libc::SIGHUP, handle_interactive_sighup as *const () as libc::sighandler_t);
            }
            log::info!("Interactive terminal detected: SIGHUP exit guard registered");
        }
    }

    let spectra_configuration = match SpectraConfig::new() {
        Ok(c) => c,
        Err(e) => {
            let err_str = e.to_string();
            let formatted = if err_str.contains("not found") || err_str.contains("Permission denied") || err_str.contains("No such file") {
                spectragql::core::error_codes::GQL_CFG_0004.format_log(&e)
            } else {
                spectragql::core::error_codes::GQL_CFG_0005.format_log(&e)
            };
            eprintln!("CRITICAL: {formatted}");
            return Err(e.into());
        }
    };
    log::info!("SPECTRAGQL CONFIGURATION: {spectra_configuration:?}");

    // Validate proxy vs admin bind_addr deterministically at config time (fail fast on port conflict)
    let admin_bind_mode = spectra_configuration
        .admin
        .resolve_bind_mode(&spectra_configuration.bind_addr)?;
    log::info!("Admin bind mode: {:?}", admin_bind_mode);

    let mut composite_service = match build_composite_service(&spectra_configuration) {
        Ok(s) => s,
        Err(e) => {
            eprintln!("CRITICAL: build_composite_service failed: {e:?}");
            return Err(e);
        }
    };

    if spectra_configuration.dns.enabled {
        composite_service.spawn_dns_refresher();
    }

    // Wire Admin plane based on config-time resolved AdminBindMode (never via EADDRINUSE)
    match admin_bind_mode {
        spectragql::core::config::AdminBindMode::Dedicated(admin_sock) => {
            if let Some(admin_proxy) = composite_service.take_dedicated_admin_service() {
                let mut admin_service = http_proxy_service_with_name(
                    &server.configuration,
                    admin_proxy,
                    "SpectraGQL-Admin",
                );
                admin_service.add_tcp(&admin_sock.to_string());
                server.add_service(admin_service);
                log::info!("SpectraGQL Admin plane listening on dedicated address {}", admin_sock);
            }
        }
        spectragql::core::config::AdminBindMode::Shared(shared_sock) => {
            log::info!(
                "SpectraGQL Admin plane sharing data-plane listener on {} (fail-closed token auth active)",
                shared_sock
            );
        }
        spectragql::core::config::AdminBindMode::Disabled => {
            composite_service.disable_admin();
            log::info!("SpectraGQL Admin plane disabled");
        }
    }

    let mut proxy_service =
        http_proxy_service_with_name(&server.configuration, composite_service, "SpectraGQL");

    // Add proxy service to server
    proxy_service.add_tcp(spectra_configuration.bind_addr.as_str());
    server.add_service(proxy_service);

    let default_target = spectra_configuration
        .gql_upstream()
        .and_then(|u| {
            u.all_target_addresses()
                .into_iter()
                .next()
                .or_else(|| (!u.addr.is_empty()).then(|| u.addr.clone()))
        })
        .unwrap_or_else(|| "app/named upstreams (no default fallback)".to_string());

    log::info!(
        "SpectraGQL Proxy starting on {}, default upstream: {}",
        spectra_configuration.bind_addr,
        default_target
    );
    server.run_forever();
}
