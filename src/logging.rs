use anyhow::Result;

#[cfg(unix)]
pub fn setup(name: &str, level: log::Level, log_to_syslog: bool) -> Result<()> {
    if log_to_syslog {
        let formatter = syslog::Formatter3164 {
            facility: syslog::Facility::LOG_USER,
            hostname: None,
            process: name.to_string(),
            pid: std::process::id(),
        };
        let logger = syslog::unix(formatter).map_err(|e| anyhow::anyhow!("{}", e))?;
        log::set_boxed_logger(Box::new(syslog::BasicLogger::new(logger)))?;
        log::set_max_level(level.to_level_filter());
    } else {
        setup_simple(level)?;
    }
    Ok(())
}

#[cfg(not(unix))]
pub fn setup(_name: &str, level: log::Level, _log_to_syslog: bool) -> Result<()> {
    setup_simple(level)
}

fn setup_simple(level: log::Level) -> Result<()> {
    simple_logger::SimpleLogger::new()
        .with_level(level.to_level_filter())
        .init()?;
    Ok(())
}
